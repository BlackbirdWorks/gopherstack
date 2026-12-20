package integration_test

import (
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/bcmdataexports"
	bcmtypes "github.com/aws/aws-sdk-go-v2/service/bcmdataexports/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIntegration_BCMDataExports_ExportLifecycle(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	cfg := newSDKConfig(t)
	ctx := t.Context()
	bucket := "bcm-it-bucket"

	_, err := createS3Client(t).CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)

	client := bcmdataexports.NewFromConfig(cfg, func(o *bcmdataexports.Options) {
		o.BaseEndpoint = aws.String(endpoint)
	})

	export := func(query string) *bcmtypes.Export {
		return &bcmtypes.Export{
			Name:      aws.String("it-export"),
			DataQuery: &bcmtypes.DataQuery{QueryStatement: aws.String(query)},
			DestinationConfigurations: &bcmtypes.DestinationConfigurations{S3Destination: &bcmtypes.S3Destination{
				S3Bucket: aws.String(bucket), S3Prefix: aws.String("out"), S3Region: aws.String("us-east-1"),
				S3OutputConfigurations: &bcmtypes.S3OutputConfigurations{
					OutputType:  bcmtypes.S3OutputTypeCustom,
					Format:      bcmtypes.FormatOptionTextOrCsv,
					Compression: bcmtypes.CompressionOptionGzip,
					Overwrite:   bcmtypes.OverwriteOptionOverwriteReport,
				},
			}},
			RefreshCadence: &bcmtypes.RefreshCadence{Frequency: bcmtypes.FrequencyOptionSynchronous},
		}
	}

	query := "SELECT line_item_usage_account_id FROM COST_AND_USAGE_REPORT"

	created, err := client.CreateExport(ctx, &bcmdataexports.CreateExportInput{
		Export:       export(query),
		ResourceTags: []bcmtypes.ResourceTag{{Key: aws.String("env"), Value: aws.String("it")}},
	})
	require.NoError(t, err)

	_, err = client.CreateExport(ctx, &bcmdataexports.CreateExportInput{Export: export(query)})
	assert.Equal(t, "ValidationException", awsErrorCode(err))

	got, err := client.GetExport(ctx, &bcmdataexports.GetExportInput{ExportArn: created.ExportArn})
	require.NoError(t, err)
	assert.Equal(t, "it-export", aws.ToString(got.Export.Name))
	assert.Equal(t, bcmtypes.ExportStatusCodeHealthy, got.ExportStatus.StatusCode)

	_, err = client.UpdateExport(ctx, &bcmdataexports.UpdateExportInput{
		ExportArn: created.ExportArn, Export: export("SELECT * FROM COST_AND_USAGE_REPORT"),
	})
	require.NoError(t, err)

	list, err := client.ListExports(ctx, &bcmdataexports.ListExportsInput{})
	require.NoError(t, err)
	assert.NotEmpty(t, list.Exports)

	require.Eventually(t, func() bool {
		execs, listErr := client.ListExecutions(ctx, &bcmdataexports.ListExecutionsInput{ExportArn: created.ExportArn})
		if listErr != nil || len(execs.Executions) == 0 {
			return false
		}

		for _, e := range execs.Executions {
			if e.ExecutionStatus == nil || e.ExecutionStatus.StatusCode != bcmtypes.ExecutionStatusCodeDeliverySuccess {
				return false
			}
		}

		return true
	}, 10*time.Second, 200*time.Millisecond)

	tags, err := client.ListTagsForResource(
		ctx,
		&bcmdataexports.ListTagsForResourceInput{ResourceArn: created.ExportArn},
	)
	require.NoError(t, err)
	assert.Len(t, tags.ResourceTags, 1)

	_, err = client.DeleteExport(ctx, &bcmdataexports.DeleteExportInput{ExportArn: created.ExportArn})
	require.NoError(t, err)

	_, err = client.GetExport(ctx, &bcmdataexports.GetExportInput{ExportArn: created.ExportArn})
	assert.Equal(t, "ResourceNotFoundException", awsErrorCode(err))
}

func TestIntegration_BCMDataExports_Tables(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	client := bcmdataexports.NewFromConfig(newSDKConfig(t), func(o *bcmdataexports.Options) {
		o.BaseEndpoint = aws.String(endpoint)
	})

	tables, err := client.ListTables(t.Context(), &bcmdataexports.ListTablesInput{})
	require.NoError(t, err)
	require.NotEmpty(t, tables.Tables)

	got, err := client.GetTable(t.Context(), &bcmdataexports.GetTableInput{TableName: tables.Tables[0].TableName})
	require.NoError(t, err)
	assert.NotEmpty(t, got.Schema)
}
