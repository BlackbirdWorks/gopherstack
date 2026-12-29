package s3tables_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/s3tables"
)

func TestManagedTables(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		namespace string
		tables    []string
		wantCount int
	}{
		{name: "one table", namespace: "b_one", tables: []string{"journal"}, wantCount: 1},
		{name: "idempotent", namespace: "b_idem", tables: []string{"journal", "journal"}, wantCount: 1},
		{name: "two tables", namespace: "b_two-x", tables: []string{"journal", "inventory"}, wantCount: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := s3tables.NewInMemoryBackend("000000000000", "us-east-1")
			arns := map[string]string{}

			for _, name := range tt.tables {
				tbl, err := b.EnsureManagedTable("aws-s3", tt.namespace, name)
				require.NoError(t, err)

				if prev, ok := arns[name]; ok {
					assert.Equal(t, prev, tbl.ARN)
				}

				arns[name] = tbl.ARN
			}

			managed, err := b.ListTableBuckets(s3tables.ListTableBucketsParams{Type: "aws"})
			require.NoError(t, err)
			require.Len(t, managed.Data, 1)
			assert.Equal(t, "aws", b.TableBucketType(managed.Data[0].ARN))

			customer, err := b.ListTableBuckets(s3tables.ListTableBucketsParams{})
			require.NoError(t, err)
			assert.Empty(t, customer.Data)

			listed, err := b.ListTables(managed.Data[0].ARN, tt.namespace, s3tables.ListTablesParams{})
			require.NoError(t, err)
			assert.Len(t, listed.Data, tt.wantCount)

			require.NoError(t, b.ReleaseManagedNamespace("aws-s3", tt.namespace))
			require.NoError(t, b.ReleaseManagedNamespace("aws-s3", tt.namespace))

			listed, err = b.ListTables(managed.Data[0].ARN, tt.namespace, s3tables.ListTablesParams{})
			require.NoError(t, err)
			assert.Empty(t, listed.Data)
		})
	}
}
