package app

import (
	"encoding/json/v2"
	"io"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/s3tables"
	s3tablestypes "github.com/aws/aws-sdk-go-v2/service/s3tables/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
)

func TestS3TablesInitialMetadataMaterialized(t *testing.T) {
	t.Parallel()

	tests := []struct {
		meta     s3tablestypes.TableMetadata
		name     string
		wantMeta bool
	}{
		{name: "no_metadata"},
		{
			name:     "schema",
			wantMeta: true,
			meta: &s3tablestypes.TableMetadataMemberIceberg{Value: s3tablestypes.IcebergMetadata{
				Schema: &s3tablestypes.IcebergSchema{Fields: []s3tablestypes.SchemaField{
					{Name: aws.String("id"), Type: aws.String("long"), Required: true},
					{Name: aws.String("ts"), Type: aws.String("timestamp")},
				}},
				Properties: map[string]string{"write.format.default": "parquet"},
			}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fx := newSFNFixture(t)
			tc := s3tables.NewFromConfig(fx.cfg)

			tb, err := tc.CreateTableBucket(
				t.Context(),
				&s3tables.CreateTableBucketInput{Name: aws.String("wh-bucket")},
			)
			require.NoError(t, err)

			_, err = tc.CreateNamespace(t.Context(), &s3tables.CreateNamespaceInput{
				TableBucketARN: tb.Arn, Namespace: []string{"ns"},
			})
			require.NoError(t, err)

			_, err = tc.CreateTable(t.Context(), &s3tables.CreateTableInput{
				TableBucketARN: tb.Arn, Namespace: aws.String("ns"), Name: aws.String("tbl"),
				Format: s3tablestypes.OpenTableFormatIceberg, Metadata: tt.meta,
			})
			require.NoError(t, err)

			loc, err := tc.GetTableMetadataLocation(t.Context(), &s3tables.GetTableMetadataLocationInput{
				TableBucketARN: tb.Arn, Namespace: aws.String("ns"), Name: aws.String("tbl"),
			})
			require.NoError(t, err)

			if !tt.wantMeta {
				assert.Empty(t, aws.ToString(loc.MetadataLocation))

				return
			}

			require.NotEmpty(t, aws.ToString(loc.MetadataLocation))
			assert.True(t, strings.HasPrefix(*loc.MetadataLocation, aws.ToString(loc.WarehouseLocation)+"/metadata/"))

			bucket, key, _ := strings.Cut(strings.TrimPrefix(*loc.MetadataLocation, "s3://"), "/")
			obj, err := s3.NewFromConfig(fx.cfg, func(o *s3.Options) { o.UsePathStyle = true }).GetObject(
				t.Context(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)},
			)
			require.NoError(t, err)

			raw, err := io.ReadAll(obj.Body)
			require.NoError(t, err)

			var doc map[string]any
			require.NoError(t, json.Unmarshal(raw, &doc, jsonx.V1()))
			assert.InDelta(t, 2, doc["format-version"], 0)
			assert.Equal(t, aws.ToString(loc.WarehouseLocation), doc["location"])
			assert.InDelta(t, 2, doc["last-column-id"], 0)
		})
	}
}

func TestS3MetadataConfigurationBackedByS3Tables(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		bucket       string
		deleteBucket bool
	}{
		{name: "plain bucket", bucket: "mdwiring"},
		{name: "hyphenated bucket", bucket: "md-wiring-b"},
		{name: "released by delete bucket", bucket: "md-wiring-c", deleteBucket: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fx := newSFNFixture(t)
			ctx := t.Context()
			s3c := s3.NewFromConfig(fx.cfg, func(o *s3.Options) { o.UsePathStyle = true })
			tc := s3tables.NewFromConfig(fx.cfg)

			_, err := s3c.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(tt.bucket)})
			require.NoError(t, err)

			_, err = s3c.CreateBucketMetadataConfiguration(ctx, &s3.CreateBucketMetadataConfigurationInput{
				Bucket: aws.String(tt.bucket),
				MetadataConfiguration: &s3types.MetadataConfiguration{
					JournalTableConfiguration: &s3types.JournalTableConfiguration{
						RecordExpiration: &s3types.RecordExpiration{Expiration: s3types.ExpirationStateDisabled},
					},
					InventoryTableConfiguration: &s3types.InventoryTableConfiguration{
						ConfigurationState: s3types.InventoryConfigurationStateEnabled,
					},
				},
			})
			require.NoError(t, err)

			got, err := s3c.GetBucketMetadataConfiguration(ctx, &s3.GetBucketMetadataConfigurationInput{
				Bucket: aws.String(tt.bucket),
			})
			require.NoError(t, err)

			res := got.GetBucketMetadataConfigurationResult.MetadataConfigurationResult
			require.NotNil(t, res)

			buckets, err := tc.ListTableBuckets(ctx, &s3tables.ListTableBucketsInput{
				Type: s3tablestypes.TableBucketTypeAws,
			})
			require.NoError(t, err)
			require.Len(t, buckets.TableBuckets, 1)
			assert.Equal(
				t, aws.ToString(res.DestinationResult.TableBucketArn), aws.ToString(buckets.TableBuckets[0].Arn),
			)

			ns := aws.ToString(res.DestinationResult.TableNamespace)
			assert.Equal(t, "b_"+tt.bucket, ns)

			tables, err := tc.ListTables(ctx, &s3tables.ListTablesInput{
				TableBucketARN: buckets.TableBuckets[0].Arn, Namespace: aws.String(ns),
			})
			require.NoError(t, err)

			arns := map[string]string{}
			for _, tbl := range tables.Tables {
				arns[aws.ToString(tbl.Name)] = aws.ToString(tbl.TableARN)
			}

			assert.Equal(t, aws.ToString(res.JournalTableConfigurationResult.TableArn), arns["journal"])
			assert.Equal(t, aws.ToString(res.InventoryTableConfigurationResult.TableArn), arns["inventory"])
			assert.Len(t, arns, 2)

			if tt.deleteBucket {
				_, err = s3c.DeleteBucket(ctx, &s3.DeleteBucketInput{Bucket: aws.String(tt.bucket)})
			} else {
				_, err = s3c.DeleteBucketMetadataConfiguration(ctx, &s3.DeleteBucketMetadataConfigurationInput{
					Bucket: aws.String(tt.bucket),
				})
			}

			require.NoError(t, err)

			tables, err = tc.ListTables(ctx, &s3tables.ListTablesInput{
				TableBucketARN: buckets.TableBuckets[0].Arn, Namespace: aws.String(ns),
			})
			require.NoError(t, err)
			assert.Empty(t, tables.Tables)
		})
	}
}
