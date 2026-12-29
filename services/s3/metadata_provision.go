package s3

import (
	"context"
	"encoding/xml"
	"errors"
	"slices"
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
	if configXML == "" || xml.Unmarshal([]byte(configXML), &cfg) != nil { // #nosec G709 -- validated at Put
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
// step. Provisioning happens before the superseded V1 destination is released, so a rejected replacement
// keeps the old table; a failed release is recorded as stale and retried.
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

	if err = b.provisionChange(ctx, bucketName, next); err != nil {
		b.rollbackMetadata(ctx, op, bucket, prev, next)

		return err
	}

	b.releaseSuperseded(ctx, bucket, prev, next)

	return nil
}

func (b *InMemoryBackend) provisionChange(ctx context.Context, bucketName string, next metadataState) error {
	if b.metadataTables == nil {
		return nil
	}

	if next.table != "" {
		if _, _, ok := metadataDestination(next.table); !ok {
			return ErrMalformedXML
		}
	}

	return b.provisionMetadataTables(ctx, bucketName)
}

func destinationKey(arnStr, table string) string { return arnStr + "|" + table }

func splitDestinationKey(key string) (string, string) {
	arnStr, table, _ := strings.Cut(key, "|")

	return arnStr, table
}

// destinationOf returns the V1 destination of a stored configuration, or "" when it names none.
func destinationOf(configXML string) string {
	if arnStr, table, ok := metadataDestination(configXML); ok {
		return destinationKey(arnStr, table)
	}

	return ""
}

// destinationReferenced reports whether a bucket other than self still stores the destination.
// A deleted bucket whose tables are already released no longer holds a reference.
func (b *InMemoryBackend) destinationReferenced(self *StoredBucket, key string) bool {
	b.mu.RLock("destinationReferenced")
	defer b.mu.RUnlock()

	for _, o := range b.buckets.All() {
		if o == self {
			continue
		}

		o.mu.RLock("destinationReferenced")
		holds := destinationOf(o.MetadataTableConfig) == key && (!o.DeletePending || o.MetadataReleasePending)
		o.mu.RUnlock()

		if holds {
			return true
		}
	}

	return false
}

// releaseDestinationIfUnreferenced deletes the destination table once no other bucket stores it.
func (b *InMemoryBackend) releaseDestinationIfUnreferenced(
	ctx context.Context, self *StoredBucket, key string,
) error {
	if b.metadataTables == nil || key == "" || b.destinationReferenced(self, key) {
		return nil
	}

	arnStr, table := splitDestinationKey(key)

	return b.metadataTables.ReleaseDestinationTable(ctx, arnStr, table)
}

// markStaleDestination records a destination whose release failed so a later change or delete retries it.
func (b *InMemoryBackend) markStaleDestination(bucket *StoredBucket, key string) {
	bucket.mu.Lock("markStaleDestination")
	defer bucket.mu.Unlock()

	if !slices.Contains(bucket.MetadataStaleDestinations, key) {
		bucket.MetadataStaleDestinations = append(slices.Clip(bucket.MetadataStaleDestinations), key)
	}
}

// drainStaleDestinations retries recorded releases, dropping entries the bucket references again.
func (b *InMemoryBackend) drainStaleDestinations(ctx context.Context, bucket *StoredBucket) error {
	bucket.mu.RLock("drainStaleDestinations")
	stale := slices.Clone(bucket.MetadataStaleDestinations)
	current := destinationOf(bucket.MetadataTableConfig)
	bucket.mu.RUnlock()

	var errs []error

	for _, key := range stale {
		if key != current {
			if err := b.releaseDestinationIfUnreferenced(ctx, bucket, key); err != nil {
				errs = append(errs, err)

				continue
			}
		}

		bucket.mu.Lock("drainStaleDestinations")
		bucket.MetadataStaleDestinations = slices.DeleteFunc(
			slices.Clone(bucket.MetadataStaleDestinations), func(k string) bool { return k == key })
		bucket.mu.Unlock()
	}

	return errors.Join(errs...)
}

// releaseSuperseded releases the V1 destination a successful change replaced; a failure leaves it stale.
func (b *InMemoryBackend) releaseSuperseded(ctx context.Context, bucket *StoredBucket, prev, next metadataState) {
	if b.metadataTables == nil {
		return
	}

	if old := destinationOf(prev.table); old != "" && old != destinationOf(next.table) {
		if err := b.releaseDestinationIfUnreferenced(ctx, bucket, old); err != nil {
			b.markStaleDestination(bucket, old)
		}
	}

	_ = b.drainStaleDestinations(ctx, bucket)
}

// rollbackMetadata restores prev after a failed change and releases what the attempt provisioned. A first-time
// V2 configuration whose tables cannot be released stays stored so deletion can retry; a V1 destination that
// cannot be released is recorded as stale.
func (b *InMemoryBackend) rollbackMetadata(
	ctx context.Context, op string, bucket *StoredBucket, prev, next metadataState,
) {
	if b.metadataTables != nil && prev.config == "" && next.config != "" {
		bucket.mu.RLock(op)
		region, name := bucket.Region, bucket.Name
		bucket.mu.RUnlock()

		if err := b.metadataTables.ReleaseMetadataTables(ctx, region, name); err != nil {
			return
		}
	}

	bucket.mu.Lock(op)
	bucket.setMetadataState(prev)
	bucket.mu.Unlock()

	added := destinationOf(next.table)
	if b.metadataTables != nil && added != "" && added != destinationOf(prev.table) {
		if err := b.releaseDestinationIfUnreferenced(ctx, bucket, added); err != nil {
			b.markStaleDestination(bucket, added)
		}
	}
}

// releaseMetadata removes the V2 tables, the V1 destination once no other bucket stores it, and any stale
// destinations. Callers hold metadataMu.
func (b *InMemoryBackend) releaseMetadata(ctx context.Context, bucket *StoredBucket) error {
	if b.metadataTables == nil {
		return nil
	}

	bucket.mu.RLock("releaseMetadata")
	region, name, current := bucket.Region, bucket.Name, destinationOf(bucket.MetadataTableConfig)
	bucket.mu.RUnlock()

	if err := b.metadataTables.ReleaseMetadataTables(ctx, region, name); err != nil {
		return err
	}

	if err := b.releaseDestinationIfUnreferenced(ctx, bucket, current); err != nil {
		return err
	}

	return b.drainStaleDestinations(ctx, bucket)
}

// releasePendingMetadata finishes the metadata cleanup of a deleted bucket, clearing its marker only once the
// tables are gone so a failure stays retryable.
func (b *InMemoryBackend) releasePendingMetadata(ctx context.Context, bucket *StoredBucket) error {
	b.metadataMu.Lock("releasePendingMetadata")
	defer b.metadataMu.Unlock()

	bucket.mu.RLock("releasePendingMetadata")
	pending := bucket.MetadataReleasePending
	bucket.mu.RUnlock()

	if !pending {
		return nil
	}

	if err := b.releaseMetadata(ctx, bucket); err != nil {
		return err
	}

	bucket.mu.Lock("releasePendingMetadata")
	bucket.MetadataReleasePending = false
	bucket.mu.Unlock()

	return nil
}
