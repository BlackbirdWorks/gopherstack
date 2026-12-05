package kinesis_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/kinesis"
)

// TestJanitor_RetentionSweep verifies that the janitor removes records older than
// the stream's configured retention period and leaves newer records intact.
func TestJanitor_RetentionSweep(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		retentionHrs  int
		recordAge     time.Duration
		wantRemaining int
	}{
		{
			name:          "old_records_evicted",
			retentionHrs:  24,
			recordAge:     25 * time.Hour,
			wantRemaining: 0,
		},
		{
			name:          "new_records_kept",
			retentionHrs:  24,
			recordAge:     1 * time.Hour,
			wantRemaining: 1,
		},
		{
			name:          "boundary_record_kept",
			retentionHrs:  1,
			recordAge:     30 * time.Minute,
			wantRemaining: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			bk := kinesis.NewInMemoryBackend()
			require.NoError(
				t,
				bk.CreateStream(context.Background(), &kinesis.CreateStreamInput{StreamName: "sweep-stream"}),
			)
			require.NoError(t, bk.SetRetentionPeriodForTest("sweep-stream", tt.retentionHrs))

			// Push a record with an artificial past arrival time.
			require.NoError(t, bk.PushOldRecordForTest("sweep-stream", 0, tt.recordAge))

			j := kinesis.NewJanitorForTest(bk, time.Minute)
			j.SweepOnceForTest(t.Context())

			assert.Equal(t, tt.wantRemaining, bk.ShardRecordCountForTest("sweep-stream", 0))
		})
	}
}

// TestJanitor_MultiStreamSweep checks that the janitor sweeps multiple streams
// independently with their own retention periods.
func TestJanitor_MultiStreamSweep(t *testing.T) {
	t.Parallel()

	bk := kinesis.NewInMemoryBackend()

	// Stream A: 24-hour retention, record is 30 hours old (should be evicted).
	require.NoError(t, bk.CreateStream(context.Background(), &kinesis.CreateStreamInput{StreamName: "stream-a"}))
	require.NoError(t, bk.SetRetentionPeriodForTest("stream-a", 24))
	require.NoError(t, bk.PushOldRecordForTest("stream-a", 0, 30*time.Hour))

	// Stream B: 48-hour retention, record is 30 hours old (should be kept).
	require.NoError(t, bk.CreateStream(context.Background(), &kinesis.CreateStreamInput{StreamName: "stream-b"}))
	require.NoError(t, bk.SetRetentionPeriodForTest("stream-b", 48))
	require.NoError(t, bk.PushOldRecordForTest("stream-b", 0, 30*time.Hour))

	j := kinesis.NewJanitorForTest(bk, time.Minute)
	j.SweepOnceForTest(t.Context())

	assert.Equal(t, 0, bk.ShardRecordCountForTest("stream-a", 0), "stream-a: old record should be evicted")
	assert.Equal(t, 1, bk.ShardRecordCountForTest("stream-b", 0), "stream-b: recent record should remain")
}

// TestJanitor_EmptyStream verifies a sweep over an empty stream is a no-op.
func TestJanitor_EmptyStream(t *testing.T) {
	t.Parallel()

	bk := kinesis.NewInMemoryBackend()
	require.NoError(t, bk.CreateStream(context.Background(), &kinesis.CreateStreamInput{StreamName: "empty"}))

	j := kinesis.NewJanitorForTest(bk, time.Minute)

	require.NotPanics(t, func() {
		j.SweepOnceForTest(t.Context())
	})

	assert.Equal(t, 0, bk.ShardRecordCountForTest("empty", 0))
}

// TestJanitor_Run_Cancel verifies that the janitor goroutine exits when ctx is cancelled.
func TestJanitor_Run_Cancel(t *testing.T) {
	t.Parallel()

	bk := kinesis.NewInMemoryBackend()
	j := kinesis.NewJanitorForTest(bk, 10*time.Millisecond)

	ctx, cancel := context.WithCancel(t.Context())

	done := make(chan struct{})

	go func() {
		j.Run(ctx)
		close(done)
	}()

	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		require.Fail(t, "janitor did not exit after context cancellation")
	}
}

// TestDeleteStream_CleansFaultEntry verifies that deleting a stream also removes any
// pending FIS fault entry to prevent unbounded map growth.
func TestDeleteStream_CleansFaultEntry(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		bk := kinesis.NewInMemoryBackend()
		require.NoError(
			t,
			bk.CreateStream(context.Background(), &kinesis.CreateStreamInput{StreamName: "fault-stream"}),
		)
		time.Sleep(streamSettleWait)

		// Inject a fault for the stream.
		bk.InjectFaultForTest("fault-stream")
		assert.True(t, bk.HasFaultForTest("fault-stream"), "fault should be present before delete")

		require.NoError(
			t,
			bk.DeleteStream(context.Background(), &kinesis.DeleteStreamInput{StreamName: "fault-stream"}),
		)
		time.Sleep(streamSettleWait)

		// The fault entry is cleaned up lazily, once the DELETING deadline is
		// physically resolved (any DescribeStream/ListStreams call) -- not at
		// the DeleteStream call itself.
		_, err := bk.DescribeStream(context.Background(), &kinesis.DescribeStreamInput{StreamName: "fault-stream"})
		require.ErrorIs(t, err, kinesis.ErrStreamNotFound)

		assert.False(t, bk.HasFaultForTest("fault-stream"), "fault entry should be removed after delete")
	})
}

// TestDeleteStream_ClearsResourcePolicyOnRecreate verifies that deleting a
// stream also removes any resource policy stored under its ARN, so
// recreating a stream with the same name does not inherit the deleted
// stream's policy.
func TestDeleteStream_ClearsResourcePolicyOnRecreate(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		bk := kinesis.NewInMemoryBackend()
		require.NoError(t, bk.CreateStream(ctx, &kinesis.CreateStreamInput{StreamName: "reused-stream"}))
		time.Sleep(streamSettleWait)

		desc, err := bk.DescribeStream(ctx, &kinesis.DescribeStreamInput{StreamName: "reused-stream"})
		require.NoError(t, err)

		require.NoError(t, bk.PutResourcePolicy(ctx, &kinesis.PutResourcePolicyInput{
			ResourceARN: desc.StreamARN,
			Policy:      `{"Version":"2012-10-17"}`,
		}))

		require.NoError(t, bk.DeleteStream(ctx, &kinesis.DeleteStreamInput{StreamName: "reused-stream"}))
		time.Sleep(streamSettleWait)
		require.NoError(t, bk.CreateStream(ctx, &kinesis.CreateStreamInput{StreamName: "reused-stream"}))

		recreated, err := bk.DescribeStream(ctx, &kinesis.DescribeStreamInput{StreamName: "reused-stream"})
		require.NoError(t, err)
		require.Equal(t, desc.StreamARN, recreated.StreamARN)

		_, err = bk.GetResourcePolicy(ctx, &kinesis.GetResourcePolicyInput{ResourceARN: recreated.StreamARN})
		require.ErrorIs(t, err, kinesis.ErrResourcePolicyNotFound)
	})
}

func TestDeleteStream_LeavesOtherStreamResourcePolicyIntact(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		bk := kinesis.NewInMemoryBackend()

		require.NoError(t, bk.CreateStream(ctx, &kinesis.CreateStreamInput{StreamName: "gone-stream"}))
		require.NoError(t, bk.CreateStream(ctx, &kinesis.CreateStreamInput{StreamName: "kept-stream"}))
		time.Sleep(streamSettleWait)

		goneDesc, err := bk.DescribeStream(ctx, &kinesis.DescribeStreamInput{StreamName: "gone-stream"})
		require.NoError(t, err)
		keptDesc, err := bk.DescribeStream(ctx, &kinesis.DescribeStreamInput{StreamName: "kept-stream"})
		require.NoError(t, err)

		require.NoError(t, bk.PutResourcePolicy(ctx, &kinesis.PutResourcePolicyInput{
			ResourceARN: goneDesc.StreamARN,
			Policy:      `{"Version":"2012-10-17","Statement":"gone"}`,
		}))
		require.NoError(t, bk.PutResourcePolicy(ctx, &kinesis.PutResourcePolicyInput{
			ResourceARN: keptDesc.StreamARN,
			Policy:      `{"Version":"2012-10-17","Statement":"kept"}`,
		}))

		require.NoError(t, bk.DeleteStream(ctx, &kinesis.DeleteStreamInput{StreamName: "gone-stream"}))
		time.Sleep(streamSettleWait)

		// Force lazy physical removal of "gone-stream" (and its resource
		// policy cleanup) via a resolving call.
		_, err = bk.DescribeStream(ctx, &kinesis.DescribeStreamInput{StreamName: "gone-stream"})
		require.ErrorIs(t, err, kinesis.ErrStreamNotFound)

		_, err = bk.GetResourcePolicy(ctx, &kinesis.GetResourcePolicyInput{ResourceARN: goneDesc.StreamARN})
		require.ErrorIs(t, err, kinesis.ErrResourcePolicyNotFound)

		kept, err := bk.GetResourcePolicy(ctx, &kinesis.GetResourcePolicyInput{ResourceARN: keptDesc.StreamARN})
		require.NoError(t, err)
		assert.JSONEq(t, `{"Version":"2012-10-17","Statement":"kept"}`, kept.Policy)
	})
}

// TestShardRecords_NoCountCap checks a shard retains every record within the
// retention period and TRIM_HORIZON pages through all of them oldest first.
func TestShardRecords_NoCountCap(t *testing.T) {
	t.Parallel()

	const total = 25000

	tests := []struct {
		name  string
		limit int
	}{
		{name: "limit 10000", limit: 10000},
		{name: "limit 5000", limit: 5000},
		{name: "limit 1000", limit: 1000},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()
				bk := kinesis.NewInMemoryBackend()
				require.NoError(t, bk.CreateStream(ctx, &kinesis.CreateStreamInput{StreamName: "big"}))
				time.Sleep(streamSettleWait)

				desc, err := bk.DescribeStream(ctx, &kinesis.DescribeStreamInput{StreamName: "big"})
				require.NoError(t, err)

				want := make([]string, 0, total)
				for range total {
					out, putErr := bk.PutRecord(ctx, &kinesis.PutRecordInput{
						StreamName: "big", PartitionKey: "pk", Data: []byte("d"),
					})
					require.NoError(t, putErr)
					want = append(want, out.SequenceNumber)
				}

				assert.Equal(t, total, bk.ShardRecordCountForTest("big", 0))

				it, err := bk.GetShardIterator(ctx, &kinesis.GetShardIteratorInput{
					StreamName:        "big",
					ShardID:           desc.Shards[0].ShardID,
					ShardIteratorType: "TRIM_HORIZON",
				})
				require.NoError(t, err)

				got := make([]string, 0, total)
				iter := it.ShardIterator
				for iter != "" && len(got) < total {
					recs, getErr := bk.GetRecords(ctx, &kinesis.GetRecordsInput{ShardIterator: iter, Limit: tt.limit})
					require.NoError(t, getErr)
					require.NotEmpty(t, recs.Records)

					for _, r := range recs.Records {
						got = append(got, r.SequenceNumber)
					}

					iter = recs.NextShardIterator
				}

				assert.Equal(t, want, got)
			})
		})
	}
}

// TestBinarySearch_FindSequencePosition verifies that GetShardIterator correctly
// locates sequence numbers using the binary-search path.
func TestBinarySearch_FindSequencePosition(t *testing.T) {
	t.Parallel()

	var bk *kinesis.InMemoryBackend
	var shardID string
	seqs := make([]string, 100)

	// Setup runs inside a synctest bubble so the 100 PutRecord calls land
	// after the stream's CREATING->ACTIVE deadline lazily elapses, without a
	// real time.Sleep -- see PARITY.md. Only setup needs this: the subtests
	// below only call GetShardIterator/GetRecords, which do not gate on
	// stream status.
	synctest.Test(t, func(t *testing.T) {
		bk = kinesis.NewInMemoryBackend()
		require.NoError(
			t,
			bk.CreateStream(context.Background(), &kinesis.CreateStreamInput{StreamName: "bsearch-stream"}),
		)
		time.Sleep(streamSettleWait)

		desc, err := bk.DescribeStream(context.Background(), &kinesis.DescribeStreamInput{StreamName: "bsearch-stream"})
		require.NoError(t, err)
		shardID = desc.Shards[0].ShardID

		for i := range 100 {
			out, putErr := bk.PutRecord(context.Background(), &kinesis.PutRecordInput{
				StreamName:   "bsearch-stream",
				PartitionKey: "pk",
				Data:         []byte("data"),
			})
			require.NoError(t, putErr)
			seqs[i] = out.SequenceNumber
		}
	})

	tests := []struct {
		name      string
		iterType  string
		seqNum    string
		wantFirst string
		wantCount int
	}{
		{
			name:      "at_first",
			iterType:  "AT_SEQUENCE_NUMBER",
			seqNum:    seqs[0],
			wantFirst: seqs[0],
			wantCount: 100,
		},
		{
			name:      "at_middle",
			iterType:  "AT_SEQUENCE_NUMBER",
			seqNum:    seqs[49],
			wantFirst: seqs[49],
			wantCount: 51,
		},
		{
			name:      "after_middle",
			iterType:  "AFTER_SEQUENCE_NUMBER",
			seqNum:    seqs[49],
			wantFirst: seqs[50],
			wantCount: 50,
		},
		{
			name:      "at_last",
			iterType:  "AT_SEQUENCE_NUMBER",
			seqNum:    seqs[99],
			wantFirst: seqs[99],
			wantCount: 1,
		},
		{
			name:      "after_last_returns_empty",
			iterType:  "AFTER_SEQUENCE_NUMBER",
			seqNum:    seqs[99],
			wantCount: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			iterOut, iterErr := bk.GetShardIterator(context.Background(), &kinesis.GetShardIteratorInput{
				StreamName:             "bsearch-stream",
				ShardID:                shardID,
				ShardIteratorType:      tt.iterType,
				StartingSequenceNumber: tt.seqNum,
			})
			require.NoError(t, iterErr)

			recs, recsErr := bk.GetRecords(context.Background(), &kinesis.GetRecordsInput{
				ShardIterator: iterOut.ShardIterator,
				Limit:         10000,
			})
			require.NoError(t, recsErr)
			assert.Len(t, recs.Records, tt.wantCount)

			if tt.wantFirst != "" && len(recs.Records) > 0 {
				assert.Equal(t, tt.wantFirst, recs.Records[0].SequenceNumber)
			}
		})
	}
}

// TestJanitor_TaskTimeout_BoundsSweep verifies that a Janitor with a non-zero
// TaskTimeout creates a bounded context for each sweep and that the janitor
// still exits cleanly when the parent context is cancelled.
func TestJanitor_TaskTimeout_BoundsSweep(t *testing.T) {
	t.Parallel()

	bk := kinesis.NewInMemoryBackend()
	j := kinesis.NewJanitorForTest(bk, 10*time.Millisecond)
	j.TaskTimeout = 30 * time.Second

	ctx, cancel := context.WithCancel(t.Context())

	done := make(chan struct{})

	go func() {
		j.Run(ctx)
		close(done)
	}()

	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		require.Fail(t, "janitor did not exit after context cancellation")
	}
}

// TestJanitor_WithTaskTimeout_ProviderPath verifies that WithJanitor propagates
// the task timeout so sweeps run with a bounded child context.
func TestJanitor_WithTaskTimeout_ProviderPath(t *testing.T) {
	t.Parallel()

	bk := kinesis.NewInMemoryBackend()

	// Push an old record that would normally be swept.
	require.NoError(t, bk.CreateStream(context.Background(), &kinesis.CreateStreamInput{StreamName: "timeout-test"}))
	require.NoError(t, bk.SetRetentionPeriodForTest("timeout-test", 24))
	require.NoError(t, bk.PushOldRecordForTest("timeout-test", 0, 30*time.Hour))

	j := kinesis.NewJanitorForTest(bk, time.Minute)
	j.TaskTimeout = 5 * time.Second // generous timeout; sweep should still complete

	j.SweepOnce(t.Context())

	// The record should be swept even with a TaskTimeout set.
	assert.Equal(t, 0, bk.ShardRecordCountForTest("timeout-test", 0),
		"old record should be swept when TaskTimeout is generous")
}

// TestKinesisJanitor_DefaultInterval verifies that a zero interval in WithJanitor
// results in the default interval being used.
func TestKinesisJanitor_DefaultInterval(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		interval time.Duration
		want     time.Duration
	}{
		{
			name:     "zero_uses_default",
			interval: 0,
			want:     kinesis.DefaultJanitorInterval,
		},
		{
			name:     "custom_interval_propagated",
			interval: 5 * time.Minute,
			want:     5 * time.Minute,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			h := kinesis.NewHandler(kinesis.NewInMemoryBackend())
			h.WithJanitor(tt.interval)

			assert.Equal(t, tt.want, h.GetJanitorInterval())
		})
	}
}

func TestRetentionPeriod_JanitorEvictsOldRecords(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		testRetentionPeriodJanitorEvictsOldRecords(t)
	})
}

func testRetentionPeriodJanitorEvictsOldRecords(t *testing.T) {
	t.Helper()

	b := newParityBackend(t)
	ctx := context.Background()

	createParityStream(t, b, "retention-test", 1)
	time.Sleep(streamSettleWait)

	err := b.SetRetentionPeriodForTest("retention-test", 1)
	require.NoError(t, err)

	err = b.PushOldRecordForTest("retention-test", 0, 2*time.Hour)
	require.NoError(t, err)

	_, err = b.PutRecord(ctx, &kinesis.PutRecordInput{
		StreamName:   "retention-test",
		PartitionKey: "pk",
		Data:         []byte("fresh"),
	})
	require.NoError(t, err)

	// The physical ring buffer still holds both records at this point -- the
	// janitor sweep below hasn't run yet. But GetShardIterator's TRIM_HORIZON
	// now resolves the retention cutoff synchronously (see
	// shard_iterators.go), so it already excludes the 2-hour-old record
	// against the stream's 1-hour retention before the janitor ever gets to
	// it -- proving retention is honored per-record, not just once the
	// background sweep catches up.
	assert.Equal(t, 2, b.ShardRecordCountForTest("retention-test", 0),
		"sanity: both records are still physically present pre-sweep")

	itOut, err := b.GetShardIterator(ctx, &kinesis.GetShardIteratorInput{
		StreamName:        "retention-test",
		ShardID:           "shardId-000000000000",
		ShardIteratorType: "TRIM_HORIZON",
	})
	require.NoError(t, err)

	rBefore, err := b.GetRecords(ctx, &kinesis.GetRecordsInput{ShardIterator: itOut.ShardIterator})
	require.NoError(t, err)
	require.Len(t, rBefore.Records, 1,
		"TRIM_HORIZON must honor the retention cutoff synchronously, even before the janitor sweeps")
	assert.Contains(t, string(rBefore.Records[0].Data), "fresh")

	j := kinesis.NewJanitorForTest(b, time.Minute)
	j.SweepOnceForTest(ctx)

	itOut2, err := b.GetShardIterator(ctx, &kinesis.GetShardIteratorInput{
		StreamName:        "retention-test",
		ShardID:           "shardId-000000000000",
		ShardIteratorType: "TRIM_HORIZON",
	})
	require.NoError(t, err)

	rAfter, err := b.GetRecords(ctx, &kinesis.GetRecordsInput{ShardIterator: itOut2.ShardIterator})
	require.NoError(t, err)
	assert.Len(t, rAfter.Records, 1, "old record must be evicted after janitor sweep")
	assert.Contains(t, string(rAfter.Records[0].Data), "fresh")
	assert.Equal(t, 1, b.ShardRecordCountForTest("retention-test", 0),
		"the janitor sweep must physically evict the expired record from the ring buffer")
}
