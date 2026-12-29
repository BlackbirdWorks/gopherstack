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

	return b.ensureTable(bucketARN, namespace, table)
}

// EnsureTableIn idempotently provisions namespace/table in an existing table bucket.
func (b *InMemoryBackend) EnsureTableIn(bucketARN, namespace, table string) (*Table, error) {
	if _, err := b.GetTableBucket(bucketARN); err != nil {
		return nil, err
	}

	return b.ensureTable(bucketARN, namespace, table)
}

// ReleaseTableIn deletes one table; an absent table or table bucket is not an error.
func (b *InMemoryBackend) ReleaseTableIn(bucketARN, namespace, table string) error {
	err := b.DeleteTable(bucketARN, []string{namespace}, table, "")
	if errors.Is(err, ErrTableNotFound) || errors.Is(err, ErrTableBucketNotFound) ||
		errors.Is(err, ErrNamespaceNotFound) {
		return nil
	}

	return err
}

func (b *InMemoryBackend) ensureTable(bucketARN, namespace, table string) (*Table, error) {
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

	for {
		pg, err := b.ListTables(bucketARN, namespace, ListTablesParams{MaxTables: maxManagedTables})
		if errors.Is(err, ErrTableBucketNotFound) {
			return nil
		}

		if err != nil {
			return err
		}

		deleted, err := b.deleteTables(bucketARN, namespace, pg.Data)
		if err != nil {
			return err
		}

		if deleted == 0 {
			break
		}
	}

	if err := b.DeleteNamespace(bucketARN, []string{namespace}); err != nil && !errors.Is(err, ErrNamespaceNotFound) {
		return err
	}

	return nil
}

// deleteTables deletes tables from one namespace and reports how many were removed.
func (b *InMemoryBackend) deleteTables(bucketARN, namespace string, tables []*Table) (int, error) {
	deleted := 0

	for _, t := range tables {
		err := b.DeleteTable(bucketARN, []string{namespace}, t.Name, "")
		if errors.Is(err, ErrTableNotFound) {
			continue
		}

		if err != nil {
			return deleted, err
		}

		deleted++
	}

	return deleted, nil
}
