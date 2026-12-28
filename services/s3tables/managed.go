package s3tables

import (
	"errors"
	"fmt"
)

const (
	bucketTypeAWS      = "aws"
	maxManagedTables   = 1000
	tableFormatIceberg = "ICEBERG"
)

func tableBucketType(tb *TableBucket) string {
	if tb.Managed {
		return bucketTypeAWS
	}

	return bucketTypeCustomer
}

// TableBucketType returns the wire type of the table bucket with the given ARN ("customer" when unknown).
func (b *InMemoryBackend) TableBucketType(bucketARN string) string {
	b.muBuckets.RLock("TableBucketType")
	defer b.muBuckets.RUnlock()

	if tb, ok := b.tableBuckets.Get(bucketARN); ok {
		return tableBucketType(tb)
	}

	return bucketTypeCustomer
}

// EnsureManagedTable idempotently provisions bucket/namespace/table for an AWS service that owns the bucket.
func (b *InMemoryBackend) EnsureManagedTable(bucketName, namespace, table string) (*Table, error) {
	bucketARN := b.TableBucketARN(bucketName)

	if _, err := b.createTableBucket(bucketName, CreateTableBucketOptions{}, true); err != nil &&
		!errors.Is(err, ErrTableBucketAlreadyExists) {
		return nil, err
	}

	ns := []string{namespace}

	if _, err := b.createNamespace(bucketARN, ns); err != nil && !errors.Is(err, ErrNamespaceAlreadyExists) {
		return nil, err
	}

	t, err := b.GetTable(bucketARN, ns, table)
	if err == nil {
		return t, nil
	}

	if !errors.Is(err, ErrTableNotFound) {
		return nil, err
	}

	t, err = b.CreateTable(bucketARN, ns, table, tableFormatIceberg, CreateTableOptions{})
	if err != nil && !errors.Is(err, ErrTableAlreadyExists) {
		return nil, fmt.Errorf("create managed table %q: %w", table, err)
	}

	if err != nil {
		return b.GetTable(bucketARN, ns, table)
	}

	return t, nil
}

// ReleaseManagedNamespace deletes the namespace and every table in it; absent state is not an error.
func (b *InMemoryBackend) ReleaseManagedNamespace(bucketName, namespace string) error {
	bucketARN := b.TableBucketARN(bucketName)

	pg, err := b.ListTables(bucketARN, namespace, ListTablesParams{MaxTables: maxManagedTables})
	if errors.Is(err, ErrTableBucketNotFound) {
		return nil
	}

	if err != nil {
		return err
	}

	for _, t := range pg.Data {
		if err = b.DeleteTable(bucketARN, []string{namespace}, t.Name, ""); err != nil &&
			!errors.Is(err, ErrTableNotFound) {
			return err
		}
	}

	if err = b.DeleteNamespace(bucketARN, []string{namespace}); err != nil && !errors.Is(err, ErrNamespaceNotFound) {
		return err
	}

	return nil
}
