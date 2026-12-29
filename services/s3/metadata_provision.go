package s3

import (
	"context"
	"encoding/xml"
	"errors"
	"strings"
)

// MetadataTable is a table the S3 Tables service holds for a bucket's metadata configuration.
type MetadataTable struct {
	BucketARN string
	ARN       string
}

// MetadataTableProvisioner creates and removes the S3 Tables tables behind a bucket's metadata configuration.
type MetadataTableProvisioner interface {
	// EnsureMetadataTable idempotently provisions table in the AWS managed table bucket for a bucket's region.
	EnsureMetadataTable(ctx context.Context, region, bucket, table string) (MetadataTable, error)
	// ReleaseMetadataTables removes every metadata table provisioned for bucket.
	ReleaseMetadataTables(ctx context.Context, region, bucket string) error
	// EnsureDestinationTable idempotently provisions table in the caller's table bucket for a V1 configuration.
	EnsureDestinationTable(ctx context.Context, tableBucketARN, table string) (MetadataTable, error)
	// ReleaseDestinationTable removes a V1 destination table; an absent table is not an error.
	ReleaseDestinationTable(ctx context.Context, tableBucketARN, table string) error
}

// SetMetadataTableProvisioner wires the S3 Tables seam; call before serving.
func (b *InMemoryBackend) SetMetadataTableProvisioner(p MetadataTableProvisioner) {
	b.metadataTables = p
}

type metadataConfigView struct {
	region, account, create, inventory, journal, annotation, destination string
}

func (b *InMemoryBackend) metadataConfigView(bucket *StoredBucket, op string) (metadataConfigView, error) {
	bucket.mu.RLock(op)
	defer bucket.mu.RUnlock()

	if bucket.MetadataConfig == "" {
		return metadataConfigView{}, ErrNoMetadataConfig
	}

	account := bucket.OwnerAccountID
	if account == "" {
		account = mockAccountID
	}

	return metadataConfigView{
		region:      bucket.Region,
		account:     account,
		create:      bucket.MetadataConfig,
		inventory:   bucket.MetadataInventoryTableConfig,
		journal:     bucket.MetadataJournalTableConfig,
		annotation:  bucket.MetadataAnnotationTableConfig,
		destination: bucket.MetadataTableConfig,
	}, nil
}

// wantedMetadataTables lists the tables the effective configuration keeps.
func wantedMetadataTables(cfg metadataConfigView) []string {
	var body metadataConfigBodyXML
	if xml.Unmarshal([]byte(cfg.create), &body) != nil {
		return nil
	}

	var out []string

	if overlayMetadataTableCfg(body.Journal, parseMetadataTableCfg(cfg.journal)) != nil {
		out = append(out, "journal")
	}

	if i := overlayMetadataTableCfg(body.Inventory, parseMetadataTableCfg(cfg.inventory)); i != nil &&
		strings.EqualFold(i.ConfigurationState, metadataStateEnabled) {
		out = append(out, "inventory")
	}

	if a := overlayMetadataTableCfg(body.Annotation, parseMetadataTableCfg(cfg.annotation)); a != nil &&
		strings.EqualFold(a.ConfigurationState, metadataStateEnabled) {
		out = append(out, "annotation")
	}

	return out
}

// ensureMetadataTables provisions the wanted tables; nil without a wired provisioner or any table.
func (b *InMemoryBackend) ensureMetadataTables(
	ctx context.Context, bucketName string, cfg metadataConfigView,
) (*metadataTables, error) {
	if b.metadataTables == nil {
		return nil, nil //nolint:nilnil // no provisioner: the caller renders the deterministic result
	}

	out := &metadataTables{byName: map[string]MetadataTable{}}

	for _, name := range wantedMetadataTables(cfg) {
		t, err := b.metadataTables.EnsureMetadataTable(ctx, cfg.region, bucketName, name)
		if err != nil {
			return nil, err
		}

		out.bucketARN = t.BucketARN
		out.byName[name] = t
	}

	if out.bucketARN == "" {
		return nil, nil //nolint:nilnil // nothing wanted
	}

	return out, nil
}

// metadataDestination parses a V1 configuration's destination; ok is false when it names no table.
func metadataDestination(configXML string) (string, string, bool) {
	var cfg metadataTableConfigXML
	if configXML == "" || xml.Unmarshal([]byte(configXML), &cfg) != nil {
		return "", "", false
	}

	d := cfg.S3TablesDestination

	return d.TableBucketArn, d.TableName, d.TableBucketArn != "" && d.TableName != ""
}

// provisionMetadataTables provisions the bucket's V2 and V1 tables. Callers hold metadataMu.
func (b *InMemoryBackend) provisionMetadataTables(ctx context.Context, bucketName string) error {
	if b.metadataTables == nil {
		return nil
	}

	b.mu.RLock("provisionMetadataTables")
	bucket, err := b.getBucket(bucketName)
	b.mu.RUnlock()

	if err != nil {
		return err
	}

	bucket.mu.RLock("provisionMetadataTables")
	v1 := bucket.MetadataTableConfig
	bucket.mu.RUnlock()

	if v1 != "" {
		arnStr, table, ok := metadataDestination(v1)
		if !ok {
			return ErrMalformedXML
		}

		if _, err = b.metadataTables.EnsureDestinationTable(ctx, arnStr, table); err != nil {
			return err
		}
	}

	cfg, err := b.metadataConfigView(bucket, "provisionMetadataTables")
	if errors.Is(err, ErrNoMetadataConfig) {
		return nil
	}

	if err != nil {
		return err
	}

	for _, name := range wantedMetadataTables(cfg) {
		if _, err = b.metadataTables.EnsureMetadataTable(ctx, cfg.region, bucketName, name); err != nil {
			return err
		}
	}

	return nil
}

// metadataState is the metadata configuration of one bucket, kept to roll a failed change back.
type metadataState struct {
	config, inventory, journal, annotation, table string
}

func (bk *StoredBucket) metadataState() metadataState {
	return metadataState{
		config: bk.MetadataConfig, inventory: bk.MetadataInventoryTableConfig,
		journal: bk.MetadataJournalTableConfig, annotation: bk.MetadataAnnotationTableConfig,
		table: bk.MetadataTableConfig,
	}
}

func (bk *StoredBucket) setMetadataState(s metadataState) {
	bk.MetadataConfig, bk.MetadataInventoryTableConfig = s.config, s.inventory
	bk.MetadataJournalTableConfig, bk.MetadataAnnotationTableConfig = s.journal, s.annotation
	bk.MetadataTableConfig = s.table
}

// changeMetadata applies mutate to the bucket's metadata configuration and provisions its tables as one
// step. A replaced V1 destination is released first, and a provisioning failure restores the previous
// configuration, releasing tables a first-time configuration left behind.
func (b *InMemoryBackend) changeMetadata(
	ctx context.Context, op, bucketName string, mutate func(*StoredBucket),
) error {
	b.metadataMu.Lock(op)
	defer b.metadataMu.Unlock()

	b.mu.RLock(op)
	bucket, err := b.getBucket(bucketName)
	b.mu.RUnlock()

	if err != nil {
		return err
	}

	bucket.mu.Lock(op)
	prev := bucket.metadataState()
	mutate(bucket)
	next := bucket.metadataState()
	bucket.mu.Unlock()

	if err = b.releaseSupersededDestination(ctx, prev, next); err != nil {
		bucket.mu.Lock(op)
		bucket.setMetadataState(prev)
		bucket.mu.Unlock()

		return err
	}

	if err = b.provisionMetadataTables(ctx, bucketName); err != nil {
		b.rollbackMetadata(ctx, op, bucket, prev)

		return err
	}

	return nil
}

// releaseSupersededDestination releases the V1 destination a change replaces.
func (b *InMemoryBackend) releaseSupersededDestination(ctx context.Context, prev, next metadataState) error {
	if b.metadataTables == nil || prev.table == "" || prev.table == next.table {
		return nil
	}

	oldARN, oldTable, ok := metadataDestination(prev.table)
	if !ok {
		return nil
	}

	if newARN, newTable, newOK := metadataDestination(next.table); newOK && newARN == oldARN && newTable == oldTable {
		return nil
	}

	return b.metadataTables.ReleaseDestinationTable(ctx, oldARN, oldTable)
}

// rollbackMetadata restores prev after a failed change. A bucket that had no configuration has nothing
// legitimate to keep, so its partially provisioned tables are released; if that fails the new configuration
// stays so deletion can retry the release.
func (b *InMemoryBackend) rollbackMetadata(ctx context.Context, op string, bucket *StoredBucket, prev metadataState) {
	if b.metadataTables != nil && prev.config == "" && prev.table == "" {
		bucket.mu.RLock(op)
		region, name, v1 := bucket.Region, bucket.Name, bucket.MetadataTableConfig
		bucket.mu.RUnlock()

		if err := b.releaseMetadata(ctx, region, name, v1); err != nil {
			return
		}
	}

	bucket.mu.Lock(op)
	bucket.setMetadataState(prev)
	bucket.mu.Unlock()
}

// releaseMetadata removes the V2 tables and, when v1 names one, its destination table. Callers hold metadataMu.
func (b *InMemoryBackend) releaseMetadata(ctx context.Context, region, bucketName, v1 string) error {
	if b.metadataTables == nil {
		return nil
	}

	if err := b.metadataTables.ReleaseMetadataTables(ctx, region, bucketName); err != nil {
		return err
	}

	if arnStr, table, ok := metadataDestination(v1); ok {
		return b.metadataTables.ReleaseDestinationTable(ctx, arnStr, table)
	}

	return nil
}

// releasePendingMetadata finishes the metadata cleanup of a deleted bucket, clearing its marker only once the
// tables are gone so a failure stays retryable.
func (b *InMemoryBackend) releasePendingMetadata(ctx context.Context, bucket *StoredBucket) error {
	b.metadataMu.Lock("releasePendingMetadata")
	defer b.metadataMu.Unlock()

	bucket.mu.RLock("releasePendingMetadata")
	pending, region, name, v1 := bucket.MetadataReleasePending, bucket.Region, bucket.Name, bucket.MetadataTableConfig
	bucket.mu.RUnlock()

	if !pending {
		return nil
	}

	if err := b.releaseMetadata(ctx, region, name, v1); err != nil {
		return err
	}

	bucket.mu.Lock("releasePendingMetadata")
	bucket.MetadataReleasePending = false
	bucket.mu.Unlock()

	return nil
}
