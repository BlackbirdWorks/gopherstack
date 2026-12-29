package s3

import (
	"context"
)

// CreateBucketMetadataConfiguration stores the metadata configuration for a bucket.
func (b *InMemoryBackend) CreateBucketMetadataConfiguration(
	ctx context.Context,
	bucketName, configXML string,
) error {
	return b.changeMetadata(ctx, "CreateBucketMetadataConfiguration", bucketName, func(bk *StoredBucket) {
		bk.MetadataConfig = configXML
		bk.MetadataInventoryTableConfig = ""
		bk.MetadataJournalTableConfig = ""
		bk.MetadataAnnotationTableConfig = ""
	})
}

// GetBucketMetadataConfiguration returns the metadata configuration for a bucket.
func (b *InMemoryBackend) GetBucketMetadataConfiguration(
	ctx context.Context,
	bucketName string,
) (string, error) {
	b.metadataMu.Lock("GetBucketMetadataConfiguration")
	defer b.metadataMu.Unlock()

	b.mu.RLock("GetBucketMetadataConfiguration")
	bucket, err := b.getBucket(bucketName)
	b.mu.RUnlock()

	if err != nil {
		return "", err
	}

	cfg, err := b.metadataConfigView(bucket, "GetBucketMetadataConfiguration")
	if err != nil {
		return "", err
	}

	tables, err := b.ensureMetadataTables(ctx, bucketName, cfg)
	if err != nil {
		return "", err
	}

	return buildMetadataConfigurationResult(
		cfg.region, cfg.account, bucketName, cfg.create,
		cfg.inventory, cfg.journal, cfg.annotation, tables,
	)
}

// DeleteBucketMetadataConfiguration clears the metadata configuration for a bucket; the configuration stays
// until its tables are released so a failed release can be retried.
func (b *InMemoryBackend) DeleteBucketMetadataConfiguration(
	ctx context.Context,
	bucketName string,
) error {
	b.metadataMu.Lock("DeleteBucketMetadataConfiguration")
	defer b.metadataMu.Unlock()

	b.mu.RLock("DeleteBucketMetadataConfiguration")
	bucket, err := b.getBucket(bucketName)
	b.mu.RUnlock()

	if err != nil {
		return err
	}

	bucket.mu.RLock("DeleteBucketMetadataConfiguration")
	region, v1 := bucket.Region, bucket.MetadataTableConfig
	bucket.mu.RUnlock()

	if err = b.releaseMetadata(ctx, region, bucketName, v1); err != nil {
		return err
	}

	bucket.mu.Lock("DeleteBucketMetadataConfiguration")
	bucket.setMetadataState(metadataState{})
	bucket.mu.Unlock()

	return nil
}

// CreateBucketMetadataTableConfiguration stores the metadata table configuration for a bucket.
func (b *InMemoryBackend) CreateBucketMetadataTableConfiguration(
	ctx context.Context,
	bucketName, configXML string,
) error {
	return b.changeMetadata(ctx, "CreateBucketMetadataTableConfiguration", bucketName, func(bk *StoredBucket) {
		bk.MetadataTableConfig = configXML
	})
}

// MetadataTableConfiguration returns the V1 configuration with the ARN of its provisioned destination
// table ("" when none is wired), both read under one lock so they describe the same configuration.
func (b *InMemoryBackend) MetadataTableConfiguration(
	ctx context.Context, bucketName string,
) (string, string, error) {
	b.metadataMu.Lock("MetadataTableConfiguration")
	defer b.metadataMu.Unlock()

	configXML, err := b.GetBucketMetadataTableConfiguration(ctx, bucketName)
	if err != nil || b.metadataTables == nil {
		return configXML, "", err
	}

	arnStr, table, ok := metadataDestination(configXML)
	if !ok {
		return configXML, "", nil
	}

	t, err := b.metadataTables.EnsureDestinationTable(ctx, arnStr, table)
	if err != nil {
		return "", "", err
	}

	return configXML, t.ARN, nil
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
	ctx context.Context,
	bucketName string,
) error {
	b.metadataMu.Lock("DeleteBucketMetadataTableConfiguration")
	defer b.metadataMu.Unlock()

	b.mu.RLock("DeleteBucketMetadataTableConfiguration")
	bucket, err := b.getBucket(bucketName)
	b.mu.RUnlock()

	if err != nil {
		return err
	}

	bucket.mu.RLock("DeleteBucketMetadataTableConfiguration")
	v1 := bucket.MetadataTableConfig
	bucket.mu.RUnlock()

	if b.metadataTables != nil {
		if arnStr, table, ok := metadataDestination(v1); ok {
			if err = b.metadataTables.ReleaseDestinationTable(ctx, arnStr, table); err != nil {
				return err
			}
		}
	}

	bucket.mu.Lock("DeleteBucketMetadataTableConfiguration")
	bucket.MetadataTableConfig = ""
	bucket.mu.Unlock()

	return nil
}

// UpdateBucketMetadataInventoryTableConfig stores the metadata inventory table
// configuration XML for an S3 Tables bucket.
func (b *InMemoryBackend) UpdateBucketMetadataInventoryTableConfig(
	ctx context.Context,
	bucketName, configXML string,
) error {
	return b.changeMetadata(ctx, "UpdateBucketMetadataInventoryTableConfig", bucketName, func(bk *StoredBucket) {
		bk.MetadataInventoryTableConfig = configXML
	})
}

// UpdateBucketMetadataJournalTableConfig stores the metadata journal table
// configuration XML for an S3 Tables bucket.
func (b *InMemoryBackend) UpdateBucketMetadataJournalTableConfig(
	ctx context.Context,
	bucketName, configXML string,
) error {
	return b.changeMetadata(ctx, "UpdateBucketMetadataJournalTableConfig", bucketName, func(bk *StoredBucket) {
		bk.MetadataJournalTableConfig = configXML
	})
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
	return b.changeMetadata(ctx, "UpdateBucketMetadataAnnotationTableConfig", bucketName, func(bk *StoredBucket) {
		bk.MetadataAnnotationTableConfig = configXML
	})
}
