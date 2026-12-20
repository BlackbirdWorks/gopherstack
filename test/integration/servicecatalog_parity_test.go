package integration_test

import (
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	sdk "github.com/aws/aws-sdk-go-v2/service/servicecatalog"
	sctypes "github.com/aws/aws-sdk-go-v2/service/servicecatalog/types"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const serviceCatalogTemplate = `{"Parameters":{"Env":{"Type":"String","Default":"dev",` +
	`"AllowedValues":["dev","prod"]}},` +
	`"Resources":{"Q":{"Type":"AWS::SQS::Queue","Properties":{"QueueName":{"Fn::Sub":"sc-it-${Env}-queue"}}}},` +
	`"Outputs":{"QueueUrl":{"Description":"the queue","Value":{"Ref":"Q"}}}}`

func TestIntegration_ServiceCatalog_ProvisionLifecycle(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	ctx := t.Context()
	bucket := "sc-it-templates"

	_, err := createS3Client(t).CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)

	_, err = createS3Client(t).PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(bucket), Key: aws.String("queue.json"), Body: strings.NewReader(serviceCatalogTemplate),
	})
	require.NoError(t, err)

	client := sdk.NewFromConfig(newSDKConfig(t), func(o *sdk.Options) { o.BaseEndpoint = aws.String(endpoint) })
	token := func() *string { return aws.String(uuid.NewString()) }

	pf, err := client.CreatePortfolio(ctx, &sdk.CreatePortfolioInput{
		DisplayName: aws.String("it-platform"), ProviderName: aws.String("it"), IdempotencyToken: token(),
	})
	require.NoError(t, err)

	pr, err := client.CreateProduct(ctx, &sdk.CreateProductInput{
		Name: aws.String("it-queue"), Owner: aws.String("team-a"),
		ProductType: sctypes.ProductTypeCloudFormationTemplate, IdempotencyToken: token(),
		ProvisioningArtifactParameters: &sctypes.ProvisioningArtifactProperties{
			Name: aws.String("v1"), Type: sctypes.ProvisioningArtifactTypeCloudFormationTemplate,
			Info: map[string]string{"LoadTemplateFromURL": "https://s3.amazonaws.com/" + bucket + "/queue.json"},
		},
	})
	require.NoError(t, err)

	productID := pr.ProductViewDetail.ProductViewSummary.ProductId
	artifactID := pr.ProvisioningArtifactDetail.Id

	_, err = client.AssociateProductWithPortfolio(ctx, &sdk.AssociateProductWithPortfolioInput{
		PortfolioId: pf.PortfolioDetail.Id, ProductId: productID,
	})
	require.NoError(t, err)

	params, err := client.DescribeProvisioningParameters(ctx, &sdk.DescribeProvisioningParametersInput{
		ProductId: productID, ProvisioningArtifactId: artifactID,
	})
	require.NoError(t, err)
	require.Len(t, params.ProvisioningArtifactParameters, 1)
	assert.Equal(t, "Env", aws.ToString(params.ProvisioningArtifactParameters[0].ParameterKey))

	_, err = client.ProvisionProduct(ctx, &sdk.ProvisionProductInput{
		ProvisionToken: token(), ProvisionedProductName: aws.String("bad-param"), ProductId: productID,
		ProvisioningArtifactId: artifactID,
		ProvisioningParameters: []sctypes.ProvisioningParameter{{Key: aws.String("Env"), Value: aws.String("nope")}},
	})
	assert.Equal(t, "InvalidParametersException", awsErrorCode(err))

	prov, err := client.ProvisionProduct(ctx, &sdk.ProvisionProductInput{
		ProvisionToken: token(), ProvisionedProductName: aws.String("it-queue-pp"), ProductId: productID,
		ProvisioningArtifactId: artifactID,
		ProvisioningParameters: []sctypes.ProvisioningParameter{{Key: aws.String("Env"), Value: aws.String("prod")}},
	})
	require.NoError(t, err)

	ppID := aws.ToString(prov.RecordDetail.ProvisionedProductId)

	require.Eventually(t, func() bool {
		d, descErr := client.DescribeRecord(ctx, &sdk.DescribeRecordInput{Id: prov.RecordDetail.RecordId})

		return descErr == nil && d.RecordDetail.Status == sctypes.RecordStatusSucceeded
	}, 2*time.Minute, time.Second)

	pp, err := client.DescribeProvisionedProduct(ctx, &sdk.DescribeProvisionedProductInput{Id: aws.String(ppID)})
	require.NoError(t, err)
	assert.Equal(t, sctypes.ProvisionedProductStatusAvailable, pp.ProvisionedProductDetail.Status)

	outs, err := client.GetProvisionedProductOutputs(ctx, &sdk.GetProvisionedProductOutputsInput{
		ProvisionedProductId: aws.String(ppID),
	})
	require.NoError(t, err)
	assert.NotEmpty(t, outs.Outputs)

	search, err := client.SearchProvisionedProducts(ctx, &sdk.SearchProvisionedProductsInput{})
	require.NoError(t, err)
	assert.NotEmpty(t, search.ProvisionedProducts)

	term, err := client.TerminateProvisionedProduct(ctx, &sdk.TerminateProvisionedProductInput{
		TerminateToken: token(), ProvisionedProductId: aws.String(ppID),
	})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		d, descErr := client.DescribeRecord(ctx, &sdk.DescribeRecordInput{Id: term.RecordDetail.RecordId})

		return descErr == nil && d.RecordDetail.Status == sctypes.RecordStatusSucceeded
	}, 2*time.Minute, time.Second)

	_, err = client.DescribeProvisionedProduct(ctx, &sdk.DescribeProvisionedProductInput{Id: aws.String(ppID)})
	assert.Equal(t, "ResourceNotFoundException", awsErrorCode(err))

	_, err = client.DeleteProduct(ctx, &sdk.DeleteProductInput{Id: productID})
	assert.NotEmpty(t, awsErrorCode(err), "product still associated with a portfolio")

	_, err = client.DisassociateProductFromPortfolio(ctx, &sdk.DisassociateProductFromPortfolioInput{
		PortfolioId: pf.PortfolioDetail.Id, ProductId: productID,
	})
	require.NoError(t, err)

	_, err = client.DeleteProduct(ctx, &sdk.DeleteProductInput{Id: productID})
	require.NoError(t, err)

	_, err = client.DeletePortfolio(ctx, &sdk.DeletePortfolioInput{Id: pf.PortfolioDetail.Id})
	require.NoError(t, err)
}
