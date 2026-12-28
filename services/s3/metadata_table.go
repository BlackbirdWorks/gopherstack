package s3

import (
	"context"
)

// CreateBucketMetadataConfiguration stores the metadata configuration for a bucket.
func (b *InMemoryBackend) CreateBucketMetadataConfiguration(
	ctx context.Context,
	bucketName, configXML string,
) error {
	b.mu.RLock("CreateBucketMetadataConfiguration")
	bucket, err := b.getBucket(bucketName)
	b.mu.RUnlock()

	if err != nil {
		return err
	}

	bucket.mu.Lock("CreateBucketMetadataConfiguration")

	bucket.MetadataConfig = configXML
	bucket.MetadataInventoryTableConfig = ""
	bucket.MetadataJournalTableConfig = ""
	bucket.MetadataAnnotationTableConfig = ""
	bucket.mu.Unlock()

	return b.provisionMetadataTables(ctx, bucketName)
}

// GetBucketMetadataConfiguration returns the metadata configuration for a bucket.
func (b *InMemoryBackend) GetBucketMetadataConfiguration(
	ctx context.Context,
	bucketName string,
) (string, error) {
	b.mu.RLock("GetBucketMetadataConfiguration")
	bucket, err := b.getBucket(bucketName)
	b.mu.RUnlock()

	if err != nil {
		return "", err
	}

	cfg, err := b.metadataConfigSnapshot(bucket, "GetBucketMetadataConfiguration")
	if err != nil {
		return "", err
	}

	return buildMetadataConfigurationResult(
		cfg.region, cfg.account, bucketName, cfg.create,
		cfg.inventory, cfg.journal, cfg.annotation, b.ensureMetadataTables(ctx, bucketName, cfg),
	)
}

// DeleteBucketMetadataConfiguration clears the metadata configuration for a bucket.
func (b *InMemoryBackend) DeleteBucketMetadataConfiguration(
	ctx context.Context,
	bucketName string,
) error {
	b.mu.RLock("DeleteBucketMetadataConfiguration")
	bucket, err := b.getBucket(bucketName)
	b.mu.RUnlock()

	if err != nil {
		return err
	}

	bucket.mu.Lock("DeleteBucketMetadataConfiguration")
	region := bucket.Region
	bucket.MetadataConfig = ""
	bucket.MetadataInventoryTableConfig = ""
	bucket.MetadataJournalTableConfig = ""
	bucket.MetadataAnnotationTableConfig = ""
	bucket.mu.Unlock()

	return b.releaseMetadataTables(ctx, region, bucketName)
}

// CreateBucketMetadataTableConfiguration stores the metadata table configuration for a bucket.
func (b *InMemoryBackend) CreateBucketMetadataTableConfiguration(
	_ context.Context,
	bucketName, configXML string,
) error {
	b.mu.RLock("CreateBucketMetadataTableConfiguration")
	bucket, err := b.getBucket(bucketName)
	b.mu.RUnlock()

	if err != nil {
		return err
	}

	bucket.mu.Lock("CreateBucketMetadataTableConfiguration")
	defer bucket.mu.Unlock()

	bucket.MetadataTableConfig = configXML

	return nil
}

// GetBucketMetadataTableConfiguration returns the metadata table configuration for a bucket.
func (b *InMemoryBackend) GetBucketMetadataTableConfiguration(
	_ context.Context,
	bucketName string,
) (string, error) {
	b.mu.RLock("GetBucketMetadataTableConfiguration")
	bucket, err := b.getBucket(bucketName)
	b.mu.RUnlock()

	if err != nil {
		return "", err
	}

	bucket.mu.RLock("GetBucketMetadataTableConfiguration")
	defer bucket.mu.RUnlock()

	if bucket.MetadataTableConfig == "" {
		return "", ErrNoMetadataTableConfig
	}

	return bucket.MetadataTableConfig, nil
}

// DeleteBucketMetadataTableConfiguration clears the metadata table configuration for a bucket.
func (b *InMemoryBackend) DeleteBucketMetadataTableConfiguration(
	_ context.Context,
	bucketName string,
) error {
	b.mu.RLock("DeleteBucketMetadataTableConfiguration")
	bucket, err := b.getBucket(bucketName)
	b.mu.RUnlock()

	if err != nil {
		return err
	}

	bucket.mu.Lock("DeleteBucketMetadataTableConfiguration")
	defer bucket.mu.Unlock()

	bucket.MetadataTableConfig = ""

	return nil
}

// UpdateBucketMetadataInventoryTableConfig stores the metadata inventory table
// configuration XML for an S3 Tables bucket.
func (b *InMemoryBackend) UpdateBucketMetadataInventoryTableConfig(
	ctx context.Context,
	bucketName, configXML string,
) error {
	b.mu.RLock("UpdateBucketMetadataInventoryTableConfig")
	bucket, err := b.getBucket(bucketName)
	b.mu.RUnlock()

	if err != nil {
		return err
	}

	bucket.mu.Lock("UpdateBucketMetadataInventoryTableConfig")
	bucket.MetadataInventoryTableConfig = configXML
	bucket.mu.Unlock()

	return b.provisionMetadataTables(ctx, bucketName)
}

// UpdateBucketMetadataJournalTableConfig stores the metadata journal table
// configuration XML for an S3 Tables bucket.
func (b *InMemoryBackend) UpdateBucketMetadataJournalTableConfig(
	ctx context.Context,
	bucketName, configXML string,
) error {
	b.mu.RLock("UpdateBucketMetadataJournalTableConfig")
	bucket, err := b.getBucket(bucketName)
	b.mu.RUnlock()

	if err != nil {
		return err
	}

	bucket.mu.Lock("UpdateBucketMetadataJournalTableConfig")
	bucket.MetadataJournalTableConfig = configXML
	bucket.mu.Unlock()

	return b.provisionMetadataTables(ctx, bucketName)
}

// UpdateBucketMetadataAnnotationTableConfig stores the annotation table
// configuration XML for an S3 Metadata configuration (real key
// "metadataAnnotationTable" -- verified against s3@v1.106.5 serializers.go:
// awsRestxml_serializeOpUpdateBucketMetadataAnnotationTableConfiguration's
// httpbinding.SplitURI("/?metadataAnnotationTable")). There is no dedicated
// Get op for this sub-config in the pinned SDK; it is exposed to the caller,
// if at all, nested inside GetBucketMetadataConfiguration's body, matching
// how the sibling inventory/journal table configs already behave here.
func (b *InMemoryBackend) UpdateBucketMetadataAnnotationTableConfig(
	ctx context.Context,
	bucketName, configXML string,
) error {
	b.mu.RLock("UpdateBucketMetadataAnnotationTableConfig")
	bucket, err := b.getBucket(bucketName)
	b.mu.RUnlock()

	if err != nil {
		return err
	}

	bucket.mu.Lock("UpdateBucketMetadataAnnotationTableConfig")
	bucket.MetadataAnnotationTableConfig = configXML
	bucket.mu.Unlock()

	return b.provisionMetadataTables(ctx, bucketName)
}
