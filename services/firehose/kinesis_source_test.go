package firehose_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/logger"
	"github.com/blackbirdworks/gopherstack/pkgs/roleauth"
	"github.com/blackbirdworks/gopherstack/services/firehose"
)

var (
	errAccessDenied    = errors.New("access denied")
	errBadSeq          = errors.New("bad sequence number")
	errIteratorExpired = errors.New("iterator expired")
)

// mockKinesisReader is a simple in-memory Kinesis reader for testing the poller.
type mockKinesisReader struct {
	listErr error
	getErr  error
	shards  []string
	records [][]byte
	ttl     time.Duration
	mu      sync.Mutex
}

func (m *mockKinesisReader) ListShards(_ string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.listErr != nil {
		return nil, m.listErr
	}

	if len(m.shards) == 0 {
		return []string{"shardId-000000000000"}, nil
	}

	return append([]string{}, m.shards...), nil
}

func (m *mockKinesisReader) GetShardIterator(_, _, afterSeq string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	pos := 0
	if afterSeq != "" {
		n, err := strconv.Atoi(afterSeq)
		if err != nil {
			return "", errBadSeq
		}

		pos = n + 1
	}

	return fmt.Sprintf("%d:%d", pos, time.Now().UnixNano()), nil
}

func (m *mockKinesisReader) GetRecords(token string, limit int) ([]firehose.KinesisRecord, string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.getErr != nil {
		return nil, "", m.getErr
	}

	posStr, createdStr, _ := strings.Cut(token, ":")
	start, _ := strconv.Atoi(posStr)
	created, _ := strconv.ParseInt(createdStr, 10, 64)

	if m.ttl > 0 && time.Since(time.Unix(0, created)) > m.ttl {
		return nil, "", errIteratorExpired
	}

	next := func(pos int) string { return fmt.Sprintf("%d:%d", pos, created) }

	if start >= len(m.records) {
		return nil, next(start), nil
	}

	end := min(start+limit, len(m.records))
	batch := make([]firehose.KinesisRecord, 0, end-start)

	for i := start; i < end; i++ {
		batch = append(batch, firehose.KinesisRecord{SequenceNumber: strconv.Itoa(i), Data: m.records[i]})
	}

	return batch, next(end), nil
}

func (m *mockKinesisReader) addRecords(recs ...[]byte) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.records = append(m.records, recs...)
}

// Ensure compile-time interface check.
var _ firehose.KinesisReader = (*mockKinesisReader)(nil)

// newFirehoseBackend creates a backend for testing.
func newFirehoseBackend(t *testing.T) *firehose.InMemoryBackend {
	t.Helper()

	b := firehose.NewInMemoryBackend("123456789012", "us-east-1")
	t.Cleanup(b.Reset) // stops any Kinesis source poller left running by the test

	return b
}

// totalRecords reads TotalRecords from the stream Metrics.
// Records slice is always nil in DescribeDeliveryStream (cleared by streamCopy),
// but Metrics is a value-copy and reflects the live counters.
func totalRecords(t *testing.T, b *firehose.InMemoryBackend, streamName string) int64 {
	t.Helper()

	stream, err := b.DescribeDeliveryStream(context.TODO(), streamName)
	if err != nil {
		return 0
	}

	return stream.Metrics.TotalRecords
}

func TestFirehose_KinesisSource_PollerDeliversSingleRecord(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		b := newFirehoseBackend(t)
		kinesis := &mockKinesisReader{}
		kinesis.addRecords([]byte("record-1"))

		b.SetKinesisBackend(kinesis)

		streamARN := "arn:aws:kinesis:us-east-1:123456789012:stream/my-stream"
		_, err := b.CreateDeliveryStream(context.TODO(), firehose.CreateDeliveryStreamInput{
			Name:               "poll-stream",
			DeliveryStreamType: "KinesisStreamAsSource",
			Source: &firehose.SourceDescription{
				KinesisStreamSourceDescription: &firehose.KinesisStreamSourceDescription{
					KinesisStreamARN: streamARN,
				},
			},
		})
		require.NoError(t, err)

		// The poller delivers the record on its first pass, then blocks on
		// its next-poll timer once the shard is drained.
		synctest.Wait()

		assert.Equal(t, int64(1), totalRecords(t, b, "poll-stream"))
	})
}

func TestFirehose_KinesisSource_PollerDeliversManyRecords(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		b := newFirehoseBackend(t)
		kinesis := &mockKinesisReader{}
		kinesis.addRecords([]byte("a"), []byte("b"), []byte("c"))

		b.SetKinesisBackend(kinesis)

		streamARN := "arn:aws:kinesis:us-east-1:123456789012:stream/multi-stream"
		_, err := b.CreateDeliveryStream(context.TODO(), firehose.CreateDeliveryStreamInput{
			Name:               "multi-poll-stream",
			DeliveryStreamType: "KinesisStreamAsSource",
			Source: &firehose.SourceDescription{
				KinesisStreamSourceDescription: &firehose.KinesisStreamSourceDescription{
					KinesisStreamARN: streamARN,
				},
			},
		})
		require.NoError(t, err)

		synctest.Wait()

		assert.Equal(t, int64(3), totalRecords(t, b, "multi-poll-stream"))
	})
}

func TestFirehose_KinesisSource_DeleteStopsPoller(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		b := newFirehoseBackend(t)
		kinesis := &mockKinesisReader{} // no records, infinite polling

		b.SetKinesisBackend(kinesis)

		streamARN := "arn:aws:kinesis:us-east-1:123456789012:stream/stop-stream"
		_, err := b.CreateDeliveryStream(context.TODO(), firehose.CreateDeliveryStreamInput{
			Name:               "stop-poll-stream",
			DeliveryStreamType: "KinesisStreamAsSource",
			Source: &firehose.SourceDescription{
				KinesisStreamSourceDescription: &firehose.KinesisStreamSourceDescription{
					KinesisStreamARN: streamARN,
				},
			},
		})
		require.NoError(t, err)

		// Let the poller reach its idle wait before deleting.
		synctest.Wait()

		err = b.DeleteDeliveryStream(context.TODO(), "stop-poll-stream")
		require.NoError(t, err)
		synctest.Wait()

		// Verify stream is gone and no panic.
		_, err = b.DescribeDeliveryStream(context.TODO(), "stop-poll-stream")
		assert.Error(t, err)
	})
}

func TestFirehose_KinesisSource_NoBackendDoesNotStart(t *testing.T) {
	t.Parallel()

	b := newFirehoseBackend(t)
	// no kinesis backend wired

	streamARN := "arn:aws:kinesis:us-east-1:123456789012:stream/no-backend"
	_, err := b.CreateDeliveryStream(context.TODO(), firehose.CreateDeliveryStreamInput{
		Name:               "no-backend-stream",
		DeliveryStreamType: "KinesisStreamAsSource",
		Source: &firehose.SourceDescription{
			KinesisStreamSourceDescription: &firehose.KinesisStreamSourceDescription{
				KinesisStreamARN: streamARN,
			},
		},
	})
	require.NoError(t, err)

	// Stream is created successfully, no goroutine started, no panic.
	assert.Equal(t, int64(0), totalRecords(t, b, "no-backend-stream"))
}

func TestFirehose_KinesisSource_ResetCancelsPoller(t *testing.T) {
	t.Parallel()

	b := newFirehoseBackend(t)
	kinesis := &mockKinesisReader{} // no records, infinite polling

	b.SetKinesisBackend(kinesis)

	streamARN := "arn:aws:kinesis:us-east-1:123456789012:stream/reset-stream"
	_, err := b.CreateDeliveryStream(context.TODO(), firehose.CreateDeliveryStreamInput{
		Name:               "reset-poll-stream",
		DeliveryStreamType: "KinesisStreamAsSource",
		Source: &firehose.SourceDescription{
			KinesisStreamSourceDescription: &firehose.KinesisStreamSourceDescription{
				KinesisStreamARN: streamARN,
			},
		},
	})
	require.NoError(t, err)

	require.Equal(t, 1, firehose.PollerCount(b), "poller must be tracked immediately after CreateDeliveryStream")

	b.Reset()

	assert.Equal(t, 0, firehose.PollerCount(b),
		"Reset must cancel and forget every running Kinesis source poller, not just clear the streams table")
}

func TestFirehose_KinesisSource_NoBackendLogsWarning(t *testing.T) {
	t.Parallel()

	b := newFirehoseBackend(t)
	// no kinesis backend wired

	var logBuf bytes.Buffer
	testLogger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelWarn}))
	ctx := logger.Save(context.TODO(), testLogger)

	streamARN := "arn:aws:kinesis:us-east-1:123456789012:stream/no-backend-logged"
	_, err := b.CreateDeliveryStream(ctx, firehose.CreateDeliveryStreamInput{
		Name:               "no-backend-logged-stream",
		DeliveryStreamType: "KinesisStreamAsSource",
		Source: &firehose.SourceDescription{
			KinesisStreamSourceDescription: &firehose.KinesisStreamSourceDescription{
				KinesisStreamARN: streamARN,
			},
		},
	})
	require.NoError(t, err)

	assert.Contains(t, logBuf.String(), "no Kinesis backend wired",
		"a stream created without a wired Kinesis backend must warn, not silently drop ingestion forever")
}

func TestFirehose_KinesisSource_DirectPutUnaffected(t *testing.T) {
	t.Parallel()

	b := newFirehoseBackend(t)
	kinesis := &mockKinesisReader{}
	b.SetKinesisBackend(kinesis)

	// Direct-put stream should work as before; no poller started.
	_, err := b.CreateDeliveryStream(context.TODO(), firehose.CreateDeliveryStreamInput{
		Name: "direct-put-stream",
	})
	require.NoError(t, err)

	err = b.PutRecord(context.TODO(), "direct-put-stream", []byte("hello"))
	require.NoError(t, err)

	// Metrics are copied (not cleared) by streamCopy so TotalRecords is reliable.
	assert.Equal(t, int64(1), totalRecords(t, b, "direct-put-stream"))
}

func TestFirehose_KinesisSource_ListShardsError_NoBlock(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		b := newFirehoseBackend(t)
		kinesis := &mockKinesisReader{listErr: errAccessDenied}
		b.SetKinesisBackend(kinesis)

		streamARN := "arn:aws:kinesis:us-east-1:123456789012:stream/error-stream"
		_, err := b.CreateDeliveryStream(context.TODO(), firehose.CreateDeliveryStreamInput{
			Name:               "error-stream",
			DeliveryStreamType: "KinesisStreamAsSource",
			Source: &firehose.SourceDescription{
				KinesisStreamSourceDescription: &firehose.KinesisStreamSourceDescription{
					KinesisStreamARN: streamARN,
				},
			},
		})
		require.NoError(t, err, "CreateDeliveryStream must succeed even when Kinesis polling will fail")

		// ListShards fails synchronously, so the poller goroutine exits
		// immediately without ever polling for records.
		synctest.Wait()

		// No panic, no records.
		assert.Equal(t, int64(0), totalRecords(t, b, "error-stream"))
	})
}

func TestFirehose_KinesisSource_RoleAuthorized(t *testing.T) {
	t.Parallel()

	tests := []struct {
		deny     map[string]bool
		name     string
		role     string
		wantRecs int64
	}{
		{name: "role may read", role: "arn:aws:iam::123456789012:role/src", wantRecs: 1},
		{name: "no role", wantRecs: 1},
		{name: "get records denied", role: "arn:aws:iam::123456789012:role/src",
			deny: map[string]bool{"kinesis:GetRecords": true}},
		{name: "untrusted role", role: "arn:aws:iam::123456789012:role/untrusted"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				b := newFirehoseBackend(t)
				kinesis := &mockKinesisReader{}
				kinesis.addRecords([]byte("record-1"))

				b.SetKinesisBackend(kinesis)
				b.SetRoleAuthorizer(denyAuthorizer{deny: tt.deny})

				_, err := b.CreateDeliveryStream(context.TODO(), firehose.CreateDeliveryStreamInput{
					Name:               "authz-stream",
					DeliveryStreamType: "KinesisStreamAsSource",
					Source: &firehose.SourceDescription{
						KinesisStreamSourceDescription: &firehose.KinesisStreamSourceDescription{
							KinesisStreamARN: "arn:aws:kinesis:us-east-1:123456789012:stream/s",
							RoleARN:          tt.role,
						},
					},
				})
				require.NoError(t, err)

				synctest.Wait()

				assert.Equal(t, tt.wantRecs, totalRecords(t, b, "authz-stream"))
			})
		})
	}
}

type switchAuthorizer struct{ open *atomic.Bool }

func (a switchAuthorizer) AuthorizeRole(_, _, _, _ string) error {
	if a.open.Load() {
		return nil
	}

	return roleauth.ErrAccessDenied
}

func TestFirehose_KinesisSource_ReadStartsOnceRoleAllowed(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		b := newFirehoseBackend(t)
		kinesis := &mockKinesisReader{}
		kinesis.addRecords([]byte("record-1"))

		open := &atomic.Bool{}

		b.SetKinesisBackend(kinesis)
		b.SetRoleAuthorizer(switchAuthorizer{open: open})

		_, err := b.CreateDeliveryStream(context.TODO(), firehose.CreateDeliveryStreamInput{
			Name:               "late-role",
			DeliveryStreamType: "KinesisStreamAsSource",
			Source: &firehose.SourceDescription{
				KinesisStreamSourceDescription: &firehose.KinesisStreamSourceDescription{
					KinesisStreamARN: "arn:aws:kinesis:us-east-1:123456789012:stream/s",
					RoleARN:          "arn:aws:iam::123456789012:role/src",
				},
			},
		})
		require.NoError(t, err)

		synctest.Wait()
		assert.Equal(t, int64(0), totalRecords(t, b, "late-role"), "denied role reads nothing")

		open.Store(true)
		time.Sleep(10 * time.Second)
		synctest.Wait()

		assert.Equal(t, int64(1), totalRecords(t, b, "late-role"), "the poller picks up after the denial clears")
	})
}

func TestFirehose_KinesisSource_RevokedRoleStopsReads(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		b := newFirehoseBackend(t)
		kinesis := &mockKinesisReader{}
		kinesis.addRecords([]byte("record-1"))

		open := &atomic.Bool{}
		open.Store(true)

		b.SetKinesisBackend(kinesis)
		b.SetRoleAuthorizer(switchAuthorizer{open: open})

		_, err := b.CreateDeliveryStream(context.TODO(), firehose.CreateDeliveryStreamInput{
			Name:               "revoked",
			DeliveryStreamType: "KinesisStreamAsSource",
			Source: &firehose.SourceDescription{
				KinesisStreamSourceDescription: &firehose.KinesisStreamSourceDescription{
					KinesisStreamARN: "arn:aws:kinesis:us-east-1:123456789012:stream/s",
					RoleARN:          "arn:aws:iam::123456789012:role/src",
				},
			},
		})
		require.NoError(t, err)

		synctest.Wait()
		assert.Equal(t, int64(1), totalRecords(t, b, "revoked"))

		open.Store(false)
		kinesis.addRecords([]byte("record-2"))
		time.Sleep(10 * time.Second)
		synctest.Wait()

		assert.Equal(t, int64(1), totalRecords(t, b, "revoked"), "a revoked role reads nothing more")

		open.Store(true)
		time.Sleep(10 * time.Second)
		synctest.Wait()

		assert.Equal(t, int64(2), totalRecords(t, b, "revoked"), "reads resume once access is restored")
	})
}

func TestFirehose_KinesisSource_ExpiredIteratorResumesWithoutReplay(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		b := newFirehoseBackend(t)
		kinesis := &mockKinesisReader{ttl: 300 * time.Second}
		kinesis.addRecords([]byte("record-1"))

		open := &atomic.Bool{}
		open.Store(true)

		b.SetKinesisBackend(kinesis)
		b.SetRoleAuthorizer(switchAuthorizer{open: open})

		_, err := b.CreateDeliveryStream(context.TODO(), firehose.CreateDeliveryStreamInput{
			Name:               "expiry",
			DeliveryStreamType: "KinesisStreamAsSource",
			Source: &firehose.SourceDescription{
				KinesisStreamSourceDescription: &firehose.KinesisStreamSourceDescription{
					KinesisStreamARN: "arn:aws:kinesis:us-east-1:123456789012:stream/s",
					RoleARN:          "arn:aws:iam::123456789012:role/src",
				},
			},
		})
		require.NoError(t, err)

		synctest.Wait()
		require.Equal(t, int64(1), totalRecords(t, b, "expiry"))

		open.Store(false)
		kinesis.addRecords([]byte("record-2"))
		time.Sleep(400 * time.Second)
		synctest.Wait()

		open.Store(true)
		time.Sleep(10 * time.Second)
		synctest.Wait()

		assert.Equal(t, int64(2), totalRecords(t, b, "expiry"), "resumes after the lapse, no replay")
	})
}
