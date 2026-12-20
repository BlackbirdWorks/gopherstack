package integration_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	cursdk "github.com/aws/aws-sdk-go-v2/service/costandusagereportservice"
	curtypes "github.com/aws/aws-sdk-go-v2/service/costandusagereportservice/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIntegration_CUR_ReportDefinitionLifecycle(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	ctx := t.Context()
	bucket := "cur-it-bucket"

	_, err := createS3Client(t).CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)

	client := cursdk.NewFromConfig(newSDKConfig(t), func(o *cursdk.Options) {
		o.BaseEndpoint = aws.String(endpoint)
	})

	def := func() *curtypes.ReportDefinition {
		return &curtypes.ReportDefinition{
			ReportName:               aws.String("it-report"),
			TimeUnit:                 curtypes.TimeUnitDaily,
			Format:                   curtypes.ReportFormatCsv,
			Compression:              curtypes.CompressionFormatGzip,
			S3Bucket:                 aws.String(bucket),
			S3Prefix:                 aws.String("reports"),
			S3Region:                 curtypes.AWSRegionUsStandard,
			AdditionalSchemaElements: []curtypes.SchemaElement{curtypes.SchemaElementResources},
		}
	}

	_, err = client.PutReportDefinition(ctx, &cursdk.PutReportDefinitionInput{
		ReportDefinition: def(),
		Tags:             []curtypes.Tag{{Key: aws.String("env"), Value: aws.String("it")}},
	})
	require.NoError(t, err)

	_, err = client.PutReportDefinition(ctx, &cursdk.PutReportDefinitionInput{ReportDefinition: def()})
	assert.Equal(t, "DuplicateReportNameException", awsErrorCode(err))

	bad := def()
	bad.TimeUnit = "WEEKLY"
	_, err = client.PutReportDefinition(ctx, &cursdk.PutReportDefinitionInput{ReportDefinition: bad})
	assert.Equal(t, "ValidationException", awsErrorCode(err))

	list, err := client.DescribeReportDefinitions(ctx, &cursdk.DescribeReportDefinitionsInput{})
	require.NoError(t, err)

	var found bool

	for _, d := range list.ReportDefinitions {
		found = found || aws.ToString(d.ReportName) == "it-report"
	}

	assert.True(t, found)

	upd := def()
	upd.S3Prefix = aws.String("reports2")
	_, err = client.ModifyReportDefinition(ctx, &cursdk.ModifyReportDefinitionInput{
		ReportName: aws.String("it-report"), ReportDefinition: upd,
	})
	require.NoError(t, err)

	tags, err := client.ListTagsForResource(ctx, &cursdk.ListTagsForResourceInput{ReportName: aws.String("it-report")})
	require.NoError(t, err)
	assert.Len(t, tags.Tags, 1)

	_, err = client.DeleteReportDefinition(
		ctx,
		&cursdk.DeleteReportDefinitionInput{ReportName: aws.String("it-report")},
	)
	require.NoError(t, err)

	_, err = client.ModifyReportDefinition(ctx, &cursdk.ModifyReportDefinitionInput{
		ReportName: aws.String("it-report"), ReportDefinition: upd,
	})
	assert.NotEmpty(t, awsErrorCode(err))
}
