package s3tables_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/s3tables"
)

func TestReleaseManagedNamespaceRemovesEveryPage(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		tables int
	}{
		{name: "one page", tables: 3},
		{name: "past one page", tables: 1001},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := s3tables.NewInMemoryBackend("000000000000", "us-east-1")

			for i := range tt.tables {
				_, err := b.EnsureManagedTable("aws-s3", "b_many", fmt.Sprintf("t%04d", i))
				require.NoError(t, err)
			}

			require.NoError(t, b.ReleaseManagedNamespace("aws-s3", "b_many"))

			left, err := b.ListTables(b.TableBucketARN("aws-s3"), "b_many", s3tables.ListTablesParams{})
			require.NoError(t, err)
			assert.Empty(t, left.Data)
		})
	}
}

func TestEnsureTableInUsesTheCallersTableBucket(t *testing.T) {
	t.Parallel()

	b := s3tables.NewInMemoryBackend("000000000000", "us-east-1")

	_, err := b.EnsureTableIn(b.TableBucketARN("missing"), "aws_s3_metadata", "meta")
	require.ErrorIs(t, err, s3tables.ErrTableBucketNotFound)

	tb, err := b.CreateTableBucket("dest", s3tables.CreateTableBucketOptions{})
	require.NoError(t, err)

	first, err := b.EnsureTableIn(tb.ARN, "aws_s3_metadata", "meta")
	require.NoError(t, err)

	again, err := b.EnsureTableIn(tb.ARN, "aws_s3_metadata", "meta")
	require.NoError(t, err)
	assert.Equal(t, first.ARN, again.ARN)

	require.NoError(t, b.ReleaseTableIn(tb.ARN, "aws_s3_metadata", "meta"))
	require.NoError(t, b.ReleaseTableIn(tb.ARN, "aws_s3_metadata", "meta"))
	require.NoError(t, b.ReleaseTableIn(b.TableBucketARN("missing"), "aws_s3_metadata", "meta"))
}
