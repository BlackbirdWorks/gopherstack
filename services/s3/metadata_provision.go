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
}

// SetMetadataTableProvisioner wires the S3 Tables seam; call before serving.
func (b *InMemoryBackend) SetMetadataTableProvisioner(p MetadataTableProvisioner) {
	b.metadataTables = p
}

type metadataConfigSnapshot struct {
	region, account, create, inventory, journal, annotation string
}

func (b *InMemoryBackend) metadataConfigSnapshot(bucket *StoredBucket, op string) (metadataConfigSnapshot, error) {
	bucket.mu.RLock(op)
	defer bucket.mu.RUnlock()

	if bucket.MetadataConfig == "" {
		return metadataConfigSnapshot{}, ErrNoMetadataConfig
	}

	account := bucket.OwnerAccountID
	if account == "" {
		account = mockAccountID
	}

	return metadataConfigSnapshot{
		region:     bucket.Region,
		account:    account,
		create:     bucket.MetadataConfig,
		inventory:  bucket.MetadataInventoryTableConfig,
		journal:    bucket.MetadataJournalTableConfig,
		annotation: bucket.MetadataAnnotationTableConfig,
	}, nil
}

// wantedMetadataTables lists the tables the effective configuration keeps.
func wantedMetadataTables(cfg metadataConfigSnapshot) []string {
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

// ensureMetadataTables provisions the wanted tables; nil when no provisioner is wired or one fails.
func (b *InMemoryBackend) ensureMetadataTables(
	ctx context.Context, bucketName string, cfg metadataConfigSnapshot,
) *metadataTables {
	if b.metadataTables == nil {
		return nil
	}

	out := &metadataTables{byName: map[string]MetadataTable{}}

	for _, name := range wantedMetadataTables(cfg) {
		t, err := b.metadataTables.EnsureMetadataTable(ctx, cfg.region, bucketName, name)
		if err != nil {
			return nil
		}

		out.bucketARN = t.BucketARN
		out.byName[name] = t
	}

	if out.bucketARN == "" {
		return nil
	}

	return out
}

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

	cfg, err := b.metadataConfigSnapshot(bucket, "provisionMetadataTables")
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

func (b *InMemoryBackend) releaseMetadataTables(ctx context.Context, region, bucketName string) error {
	if b.metadataTables == nil {
		return nil
	}

	return b.metadataTables.ReleaseMetadataTables(ctx, region, bucketName)
}
