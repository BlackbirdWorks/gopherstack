package glue_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	gluesdk "github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSDK_GlossaryAndFormTimestamps(t *testing.T) {
	t.Parallel()

	client, _ := newRealClientWithHandler(t)
	ctx := t.Context()

	g, err := client.CreateGlossary(ctx, &gluesdk.CreateGlossaryInput{Name: aws.String("terms")})
	require.NoError(t, err)

	gotG, err := client.GetGlossary(ctx, &gluesdk.GetGlossaryInput{Identifier: g.Id})
	require.NoError(t, err)
	require.NotNil(t, gotG.CreatedAt)
	require.NotNil(t, gotG.UpdatedAt)
	assert.False(t, gotG.CreatedAt.IsZero())

	listed, err := client.ListGlossaries(ctx, &gluesdk.ListGlossariesInput{})
	require.NoError(t, err)
	require.Len(t, listed.Items, 1)
	assert.NotNil(t, listed.Items[0].CreatedAt)
	assert.NotNil(t, listed.Items[0].UpdatedAt)

	term, err := client.CreateGlossaryTerm(ctx, &gluesdk.CreateGlossaryTermInput{
		GlossaryIdentifier: g.Id, Name: aws.String("PII"),
	})
	require.NoError(t, err)

	gotT, err := client.GetGlossaryTerm(ctx, &gluesdk.GetGlossaryTermInput{Identifier: term.Id})
	require.NoError(t, err)
	assert.NotNil(t, gotT.CreatedAt)
	assert.NotNil(t, gotT.UpdatedAt)

	terms, err := client.ListGlossaryTerms(ctx, &gluesdk.ListGlossaryTermsInput{GlossaryIdentifier: g.Id})
	require.NoError(t, err)
	require.Len(t, terms.Items, 1)
	assert.NotNil(t, terms.Items[0].CreatedAt)
	assert.NotNil(t, terms.Items[0].UpdatedAt)

	_, err = client.PutFormType(ctx, &gluesdk.PutFormTypeInput{
		Name: aws.String("SchemaForm"), Schema: aws.String(`{"type":"object"}`),
	})
	require.NoError(t, err)

	gotF, err := client.GetFormType(ctx, &gluesdk.GetFormTypeInput{Identifier: aws.String("SchemaForm")})
	require.NoError(t, err)
	assert.NotNil(t, gotF.UpdatedAt)

	forms, err := client.ListFormTypes(ctx, &gluesdk.ListFormTypesInput{})
	require.NoError(t, err)
	require.Len(t, forms.Items, 1)
	assert.NotNil(t, forms.Items[0].UpdatedAt)
}

func TestSDK_ResourceURILastModified(t *testing.T) {
	t.Parallel()

	client, _ := newRealClientWithHandler(t)
	ctx := t.Context()

	_, err := client.CreateDatabase(ctx, &gluesdk.CreateDatabaseInput{
		DatabaseInput: &types.DatabaseInput{Name: aws.String("udfdb")},
	})
	require.NoError(t, err)

	_, err = client.CreateUserDefinedFunction(ctx, &gluesdk.CreateUserDefinedFunctionInput{
		DatabaseName: aws.String("udfdb"),
		FunctionInput: &types.UserDefinedFunctionInput{
			FunctionName: aws.String("f"),
			ClassName:    aws.String("com.example.F"),
			ResourceUris: []types.ResourceUri{{ResourceType: types.ResourceTypeJar, Uri: aws.String("s3://b/f.jar")}},
		},
	})
	require.NoError(t, err)

	got, err := client.GetUserDefinedFunction(ctx, &gluesdk.GetUserDefinedFunctionInput{
		DatabaseName: aws.String("udfdb"), FunctionName: aws.String("f"),
	})
	require.NoError(t, err)
	require.Len(t, got.UserDefinedFunction.ResourceUris, 1)
	assert.NotNil(t, got.UserDefinedFunction.ResourceUris[0].LastModified)
}

func TestSDK_IntegrationTargetNamespace(t *testing.T) {
	t.Parallel()

	client, _ := newRealClientWithHandler(t)
	ctx := t.Context()

	created, err := client.CreateIntegration(ctx, &gluesdk.CreateIntegrationInput{
		IntegrationName:   aws.String("ig"),
		SourceArn:         aws.String("arn:aws:rds:us-east-1:" + testAccountID + ":cluster:src"),
		TargetArn:         aws.String("arn:aws:glue:us-east-1:" + testAccountID + ":database/tgt"),
		IntegrationConfig: &types.IntegrationConfig{TargetNamespace: aws.String("analytics")},
	})
	require.NoError(t, err)
	require.NotNil(t, created.IntegrationConfig)
	assert.Equal(t, "analytics", aws.ToString(created.IntegrationConfig.TargetNamespace))
}
