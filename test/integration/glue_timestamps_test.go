package integration_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	gluesdk "github.com/aws/aws-sdk-go-v2/service/glue"
	gluetypes "github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIntegration_Glue_TimestampAndNamespaceMembers(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	ctx := t.Context()
	client := createGlueClient(t)
	suffix := uuid.NewString()[:8]

	g, err := client.CreateGlossary(ctx, &gluesdk.CreateGlossaryInput{Name: aws.String("terms-" + suffix)})
	require.NoError(t, err)

	gotG, err := client.GetGlossary(ctx, &gluesdk.GetGlossaryInput{Identifier: g.Id})
	require.NoError(t, err)
	require.NotNil(t, gotG.CreatedAt)
	require.NotNil(t, gotG.UpdatedAt)
	assert.False(t, gotG.CreatedAt.IsZero())

	term, err := client.CreateGlossaryTerm(ctx, &gluesdk.CreateGlossaryTermInput{
		GlossaryIdentifier: g.Id, Name: aws.String("PII"),
	})
	require.NoError(t, err)

	terms, err := client.ListGlossaryTerms(ctx, &gluesdk.ListGlossaryTermsInput{GlossaryIdentifier: g.Id})
	require.NoError(t, err)
	require.Len(t, terms.Items, 1)
	assert.Equal(t, aws.ToString(term.Id), aws.ToString(terms.Items[0].Id))
	assert.NotNil(t, terms.Items[0].CreatedAt)
	assert.NotNil(t, terms.Items[0].UpdatedAt)

	formName := "SchemaForm" + suffix
	_, err = client.PutFormType(ctx, &gluesdk.PutFormTypeInput{
		Name: aws.String(formName), Schema: aws.String(`{"type":"object"}`),
	})
	require.NoError(t, err)

	gotF, err := client.GetFormType(ctx, &gluesdk.GetFormTypeInput{Identifier: aws.String(formName)})
	require.NoError(t, err)
	assert.NotNil(t, gotF.UpdatedAt)

	created, err := client.CreateIntegration(ctx, &gluesdk.CreateIntegrationInput{
		IntegrationName:   aws.String("ig-" + suffix),
		SourceArn:         aws.String("arn:aws:rds:us-east-1:000000000000:cluster:src"),
		TargetArn:         aws.String("arn:aws:glue:us-east-1:000000000000:database/tgt"),
		IntegrationConfig: &gluetypes.IntegrationConfig{TargetNamespace: aws.String("analytics")},
	})
	require.NoError(t, err)
	require.NotNil(t, created.IntegrationConfig)
	assert.Equal(t, "analytics", aws.ToString(created.IntegrationConfig.TargetNamespace))
}
