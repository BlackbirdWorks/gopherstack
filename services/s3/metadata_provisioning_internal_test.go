package s3

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk_s3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	eventuallyWait = 10 * time.Second
	eventuallyTick = time.Millisecond
)

var errProvisionFailed = errors.New("provisioner down")

const (
	v2ConfigXML = `<MetadataConfiguration><JournalTableConfiguration><RecordExpiration>` +
		`<Expiration>DISABLED</Expiration></RecordExpiration></JournalTableConfiguration></MetadataConfiguration>`
	v1ConfigXML = `<MetadataTableConfiguration><S3TablesDestination>` +
		`<TableBucketArn>arn:aws:s3tables:us-east-1:000000000000:bucket/dest</TableBucketArn>` +
		`<TableName>meta</TableName></S3TablesDestination></MetadataTableConfiguration>`
)

type recordingProvisioner struct {
	ensureErr    error
	releaseErr   error
	tables       map[string]bool
	gate         chan struct{}
	entered      chan struct{}
	failOn       string
	mu           sync.Mutex
	releaseCalls int
}

func newRecordingProvisioner() *recordingProvisioner {
	return &recordingProvisioner{tables: map[string]bool{}}
}

func (p *recordingProvisioner) ensure(key, arnStr string) (MetadataTable, error) {
	p.mu.Lock()
	err, gate, entered := p.ensureErr, p.gate, p.entered
	p.entered = nil
	p.mu.Unlock()

	if entered != nil {
		close(entered)
	}

	if gate != nil {
		<-gate
	}

	if err != nil {
		return MetadataTable{}, err
	}

	p.mu.Lock()
	if p.failOn != "" && strings.HasSuffix(key, "|"+p.failOn) {
		p.mu.Unlock()

		return MetadataTable{}, errProvisionFailed
	}

	p.tables[key] = true
	p.mu.Unlock()

	return MetadataTable{BucketARN: "arn:aws:s3tables:us-east-1:000000000000:bucket/aws-s3", ARN: arnStr}, nil
}

func (p *recordingProvisioner) release(prefix string) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.releaseCalls++

	if p.releaseErr != nil {
		return p.releaseErr
	}

	for k := range p.tables {
		if len(k) >= len(prefix) && k[:len(prefix)] == prefix {
			delete(p.tables, k)
		}
	}

	return nil
}

func (p *recordingProvisioner) EnsureMetadataTable(_ context.Context, _, bucket, table string) (MetadataTable, error) {
	return p.ensure("v2|"+bucket+"|"+table, "arn:aws:s3tables:us-east-1:000000000000:table/"+table)
}

func (p *recordingProvisioner) ReleaseMetadataTables(_ context.Context, _, bucket string) error {
	return p.release("v2|" + bucket + "|")
}

func (p *recordingProvisioner) EnsureDestinationTable(
	_ context.Context, bucketARN, table string,
) (MetadataTable, error) {
	return p.ensure("v1|"+bucketARN+"|"+table, bucketARN+"/table/real-"+table)
}

func (p *recordingProvisioner) ReleaseDestinationTable(_ context.Context, bucketARN, table string) error {
	return p.releaseExact("v1|" + bucketARN + "|" + table)
}

func (p *recordingProvisioner) releaseExact(key string) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.releaseCalls++

	if p.releaseErr != nil {
		return p.releaseErr
	}

	delete(p.tables, key)

	return nil
}

func (p *recordingProvisioner) tableCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()

	return len(p.tables)
}

func newProvisionedBackend(t *testing.T, bucket string) (*InMemoryBackend, *recordingProvisioner) {
	t.Helper()

	b := NewInMemoryBackend(&ZstdCompressor{})
	p := newRecordingProvisioner()
	b.SetMetadataTableProvisioner(p)

	_, err := b.CreateBucket(t.Context(), &sdk_s3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)

	return b, p
}

func TestMetadataTableConfigurationProvisionsDestination(t *testing.T) {
	t.Parallel()

	tests := []struct {
		ensureErr  error
		releaseErr error
		name       string
		wantStored bool
		wantTables int
	}{
		{name: "provisions the requested destination", wantStored: true, wantTables: 1},
		{name: "provisioning failure stores nothing", ensureErr: errProvisionFailed},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b, p := newProvisionedBackend(t, "v1bucket")
			p.ensureErr = tt.ensureErr

			err := b.CreateBucketMetadataTableConfiguration(t.Context(), "v1bucket", v1ConfigXML)
			require.ErrorIs(t, err, tt.ensureErr)

			_, getErr := b.GetBucketMetadataTableConfiguration(t.Context(), "v1bucket")
			assert.Equal(t, tt.wantStored, getErr == nil)
			assert.Equal(t, tt.wantTables, p.tableCount())

			if !tt.wantStored {
				return
			}

			_, arnStr, err := b.MetadataTableConfiguration(t.Context(), "v1bucket")
			require.NoError(t, err)
			assert.Equal(t, "arn:aws:s3tables:us-east-1:000000000000:bucket/dest/table/real-meta", arnStr)

			p.releaseErr = errProvisionFailed
			require.ErrorIs(t, b.DeleteBucketMetadataTableConfiguration(t.Context(), "v1bucket"), errProvisionFailed)

			_, getErr = b.GetBucketMetadataTableConfiguration(t.Context(), "v1bucket")
			require.NoError(t, getErr, "a failed release keeps the configuration")

			p.releaseErr = nil
			require.NoError(t, b.DeleteBucketMetadataTableConfiguration(t.Context(), "v1bucket"))
			assert.Zero(t, p.tableCount())
		})
	}
}

func TestMetadataConfigurationReportsProvisioningFailure(t *testing.T) {
	t.Parallel()

	b, p := newProvisionedBackend(t, "v2bucket")
	require.NoError(t, b.CreateBucketMetadataConfiguration(t.Context(), "v2bucket", v2ConfigXML))

	p.mu.Lock()
	p.ensureErr = errProvisionFailed
	p.mu.Unlock()

	_, err := b.GetBucketMetadataConfiguration(t.Context(), "v2bucket")
	require.ErrorIs(t, err, errProvisionFailed)
}

func TestDeleteBucketRetriesFailedMetadataCleanup(t *testing.T) {
	t.Parallel()

	b, p := newProvisionedBackend(t, "retry")
	require.NoError(t, b.CreateBucketMetadataConfiguration(t.Context(), "retry", v2ConfigXML))
	require.Equal(t, 1, p.tableCount())

	p.releaseErr = errProvisionFailed

	_, err := b.DeleteBucket(t.Context(), &sdk_s3.DeleteBucketInput{Bucket: aws.String("retry")})
	require.ErrorIs(t, err, errProvisionFailed)

	NewJanitor(b, Settings{}).DrainPendingBucketsOnce(t.Context())

	b.mu.RLock("test")
	_, stillThere := b.buckets.Get("retry")
	b.mu.RUnlock()

	require.True(t, stillThere, "the janitor must not drop a bucket whose cleanup is outstanding")

	p.releaseErr = nil

	_, err = b.DeleteBucket(t.Context(), &sdk_s3.DeleteBucketInput{Bucket: aws.String("retry")})
	require.NoError(t, err)
	assert.Zero(t, p.tableCount())

	NewJanitor(b, Settings{}).DrainPendingBucketsOnce(t.Context())

	b.mu.RLock("test")
	_, stillThere = b.buckets.Get("retry")
	b.mu.RUnlock()

	assert.False(t, stillThere)
}

func TestJanitorCompletesMetadataCleanup(t *testing.T) {
	t.Parallel()

	b, p := newProvisionedBackend(t, "janitor")
	require.NoError(t, b.CreateBucketMetadataConfiguration(t.Context(), "janitor", v2ConfigXML))

	p.releaseErr = errProvisionFailed

	_, err := b.DeleteBucket(t.Context(), &sdk_s3.DeleteBucketInput{Bucket: aws.String("janitor")})
	require.Error(t, err)

	p.releaseErr = nil

	NewJanitor(b, Settings{}).DrainPendingBucketsOnce(t.Context())

	assert.Zero(t, p.tableCount(), "the janitor releases the tables before dropping the bucket")
}

func TestMetadataProvisioningSerializesWithDeletion(t *testing.T) {
	t.Parallel()

	b, p := newProvisionedBackend(t, "serial")
	require.NoError(t, b.CreateBucketMetadataConfiguration(t.Context(), "serial", v2ConfigXML))
	require.NoError(t, b.DeleteBucketMetadataConfiguration(t.Context(), "serial"))
	require.NoError(t, b.CreateBucketMetadataConfiguration(t.Context(), "serial", v2ConfigXML))

	p.mu.Lock()
	p.gate = make(chan struct{})
	p.entered = make(chan struct{})
	entered, gate := p.entered, p.gate
	p.mu.Unlock()

	var wg sync.WaitGroup

	wg.Go(func() {
		_, _ = b.GetBucketMetadataConfiguration(t.Context(), "serial")
	})

	<-entered

	wg.Go(func() {
		_ = b.DeleteBucketMetadataConfiguration(t.Context(), "serial")
	})

	require.Eventually(t, func() bool { return b.metadataMu.WriteWaiters() == 1 }, eventuallyWait, eventuallyTick,
		"deletion must wait for the in-flight provisioning")

	close(gate)
	wg.Wait()

	assert.Zero(t, p.tableCount(), "no table survives the deletion")
}

const v2InventoryXML = `<MetadataConfiguration><JournalTableConfiguration><RecordExpiration>` +
	`<Expiration>DISABLED</Expiration></RecordExpiration></JournalTableConfiguration>` +
	`<InventoryTableConfiguration><ConfigurationState>ENABLED</ConfigurationState>` +
	`</InventoryTableConfiguration></MetadataConfiguration>`

func TestPartiallyProvisionedMetadataStaysTracked(t *testing.T) {
	t.Parallel()

	tests := []struct {
		releaseErr error
		name       string
		wantTables int
		wantStored bool
	}{
		{name: "partial tables are released"},
		{
			name: "failed release keeps the configuration", releaseErr: errProvisionFailed,
			wantTables: 1, wantStored: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b, p := newProvisionedBackend(t, "partial")
			p.failOn = "inventory"
			p.releaseErr = tt.releaseErr

			err := b.CreateBucketMetadataConfiguration(t.Context(), "partial", v2InventoryXML)
			require.ErrorIs(t, err, errProvisionFailed)
			assert.Equal(t, tt.wantTables, p.tableCount())

			bk, _ := b.buckets.Get("partial")
			assert.Equal(t, tt.wantStored, bk.MetadataConfig != "")

			p.releaseErr = nil
			_, err = b.DeleteBucket(t.Context(), &sdk_s3.DeleteBucketInput{Bucket: aws.String("partial")})
			require.NoError(t, err)
			assert.Zero(t, p.tableCount(), "deleting the bucket leaves no table behind")
		})
	}
}

func TestReplacingV1DestinationReleasesTheOldOne(t *testing.T) {
	t.Parallel()

	const (
		other = `<MetadataTableConfiguration><S3TablesDestination>` +
			`<TableBucketArn>arn:aws:s3tables:us-east-1:000000000000:bucket/dest2</TableBucketArn>` +
			`<TableName>meta2</TableName></S3TablesDestination></MetadataTableConfiguration>`
	)

	tests := []struct {
		releaseErr error
		name       string
		second     string
		wantTables int
	}{
		{name: "same destination", second: v1ConfigXML, wantTables: 1},
		{name: "new destination", second: other, wantTables: 1},
		{name: "release failure is retried later", second: other, releaseErr: errProvisionFailed, wantTables: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b, p := newProvisionedBackend(t, "swap")
			require.NoError(t, b.CreateBucketMetadataTableConfiguration(t.Context(), "swap", v1ConfigXML))

			p.releaseErr = tt.releaseErr
			err := b.CreateBucketMetadataTableConfiguration(t.Context(), "swap", tt.second)
			require.NoError(t, err)
			assert.Equal(t, tt.wantTables, p.tableCount())

			p.releaseErr = nil
			require.NoError(t, b.DeleteBucketMetadataTableConfiguration(t.Context(), "swap"))
			assert.Zero(t, p.tableCount(), "deleting the configuration leaves no destination table")
		})
	}
}

func TestMetadataTableConfigurationIsOneSnapshot(t *testing.T) {
	t.Parallel()

	const second = `<MetadataTableConfiguration><S3TablesDestination>` +
		`<TableBucketArn>arn:aws:s3tables:us-east-1:000000000000:bucket/dest2</TableBucketArn>` +
		`<TableName>meta2</TableName></S3TablesDestination></MetadataTableConfiguration>`

	b, p := newProvisionedBackend(t, "snap")
	require.NoError(t, b.CreateBucketMetadataTableConfiguration(t.Context(), "snap", v1ConfigXML))

	p.mu.Lock()
	p.gate, p.entered = make(chan struct{}), make(chan struct{})
	entered, gate := p.entered, p.gate
	p.mu.Unlock()

	var (
		wg            sync.WaitGroup
		gotXML, gotTA string
		getErr        error
	)

	wg.Go(func() {
		gotXML, gotTA, getErr = b.MetadataTableConfiguration(t.Context(), "snap")
	})

	<-entered

	wg.Go(func() {
		_ = b.CreateBucketMetadataTableConfiguration(t.Context(), "snap", second)
	})

	require.Eventually(t, func() bool { return b.metadataMu.WriteWaiters() == 1 }, eventuallyWait, eventuallyTick,
		"the replacement waits for the read in flight")

	close(gate)
	wg.Wait()

	require.NoError(t, getErr)
	assert.Equal(t, v1ConfigXML, gotXML)
	assert.Contains(t, gotTA, "/dest/", "the ARN describes the configuration that was returned")
}

const v1OtherXML = `<MetadataTableConfiguration><S3TablesDestination>` +
	`<TableBucketArn>arn:aws:s3tables:us-east-1:000000000000:bucket/dest2</TableBucketArn>` +
	`<TableName>meta2</TableName></S3TablesDestination></MetadataTableConfiguration>`

func TestRejectedV1ReplacementKeepsTheExistingTable(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		second  string
		failOn  string
		wantErr bool
	}{
		{name: "malformed replacement", second: `<MetadataTableConfiguration/>`, wantErr: true},
		{name: "unparseable replacement", second: `<`, wantErr: true},
		{name: "valid replacement", second: v1OtherXML},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b, p := newProvisionedBackend(t, "keep")
			require.NoError(t, b.CreateBucketMetadataTableConfiguration(t.Context(), "keep", v1ConfigXML))

			err := b.CreateBucketMetadataTableConfiguration(t.Context(), "keep", tt.second)
			assert.Equal(t, tt.wantErr, err != nil)
			assert.Equal(t, 1, p.tableCount())

			got, err := b.GetBucketMetadataTableConfiguration(t.Context(), "keep")
			require.NoError(t, err)

			if tt.wantErr {
				assert.Equal(t, v1ConfigXML, got)
				assert.True(t, p.tables["v1|arn:aws:s3tables:us-east-1:000000000000:bucket/dest|meta"])
			}
		})
	}
}

func TestV1DestinationIsReleasedWithItsLastReference(t *testing.T) {
	t.Parallel()

	tests := []struct {
		release func(*testing.T, *InMemoryBackend, string)
		name    string
	}{
		{name: "delete configuration", release: func(t *testing.T, b *InMemoryBackend, name string) {
			t.Helper()
			require.NoError(t, b.DeleteBucketMetadataTableConfiguration(t.Context(), name))
		}},
		{name: "replace configuration", release: func(t *testing.T, b *InMemoryBackend, name string) {
			t.Helper()
			require.NoError(t, b.CreateBucketMetadataTableConfiguration(t.Context(), name, v1OtherXML))
		}},
		{name: "delete bucket", release: func(t *testing.T, b *InMemoryBackend, name string) {
			t.Helper()
			_, err := b.DeleteBucket(t.Context(), &sdk_s3.DeleteBucketInput{Bucket: aws.String(name)})
			require.NoError(t, err)
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b, p := newProvisionedBackend(t, "x")
			_, err := b.CreateBucket(t.Context(), &sdk_s3.CreateBucketInput{Bucket: aws.String("y")})
			require.NoError(t, err)

			require.NoError(t, b.CreateBucketMetadataTableConfiguration(t.Context(), "x", v1ConfigXML))
			require.NoError(t, b.CreateBucketMetadataTableConfiguration(t.Context(), "y", v1ConfigXML))

			tt.release(t, b, "x")
			assert.True(t, p.tables["v1|arn:aws:s3tables:us-east-1:000000000000:bucket/dest|meta"],
				"y still references the destination")

			require.NoError(t, b.DeleteBucketMetadataTableConfiguration(t.Context(), "y"))
			assert.False(t, p.tables["v1|arn:aws:s3tables:us-east-1:000000000000:bucket/dest|meta"],
				"the last reference releases it")
		})
	}
}

func TestStaleV1DestinationSurvivesAFailedRelease(t *testing.T) {
	t.Parallel()

	b, p := newProvisionedBackend(t, "stale")
	require.NoError(t, b.CreateBucketMetadataTableConfiguration(t.Context(), "stale", v1ConfigXML))

	p.mu.Lock()
	p.releaseErr = errProvisionFailed
	p.mu.Unlock()

	require.NoError(t, b.CreateBucketMetadataTableConfiguration(t.Context(), "stale", v1OtherXML))

	bk, _ := b.buckets.Get("stale")
	assert.Len(t, bk.MetadataStaleDestinations, 1)

	require.Error(t, b.DeleteBucketMetadataTableConfiguration(t.Context(), "stale"))

	p.mu.Lock()
	p.releaseErr = nil
	p.mu.Unlock()

	require.NoError(t, b.DeleteBucketMetadataTableConfiguration(t.Context(), "stale"))
	assert.Zero(t, p.tableCount())
	assert.Empty(t, bk.MetadataStaleDestinations)
}

func TestDeleteBucketReleasesStaleOnlyDestinations(t *testing.T) {
	t.Parallel()

	b, p := newProvisionedBackend(t, "stale-only")
	_, err := p.EnsureDestinationTable(t.Context(), "arn:aws:s3tables:us-east-1:000000000000:bucket/dest", "meta")
	require.NoError(t, err)

	bk, _ := b.buckets.Get("stale-only")
	bk.MetadataStaleDestinations = []string{
		destinationKey("arn:aws:s3tables:us-east-1:000000000000:bucket/dest", "meta"),
	}

	p.mu.Lock()
	p.releaseErr = errProvisionFailed
	p.mu.Unlock()

	_, err = b.DeleteBucket(t.Context(), &sdk_s3.DeleteBucketInput{Bucket: aws.String("stale-only")})
	require.Error(t, err)
	assert.True(t, bk.MetadataReleasePending, "a failed release keeps the cleanup pending")
	assert.Equal(t, 1, p.tableCount())

	p.mu.Lock()
	p.releaseErr = nil
	p.mu.Unlock()

	_, err = b.DeleteBucket(t.Context(), &sdk_s3.DeleteBucketInput{Bucket: aws.String("stale-only")})
	require.NoError(t, err)
	assert.Zero(t, p.tableCount())
	assert.False(t, bk.MetadataReleasePending)
}
