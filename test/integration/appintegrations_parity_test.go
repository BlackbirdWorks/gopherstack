package integration_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk "github.com/aws/aws-sdk-go-v2/service/appintegrations"
	"github.com/aws/aws-sdk-go-v2/service/appintegrations/types"
	kmssdk "github.com/aws/aws-sdk-go-v2/service/kms"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func createAppIntegrationsClient(t *testing.T) *sdk.Client {
	t.Helper()

	return sdk.NewFromConfig(newSDKConfig(t), func(o *sdk.Options) {
		o.BaseEndpoint = aws.String(endpoint)
	})
}

func TestIntegration_AppIntegrations_Application(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	client := createAppIntegrationsClient(t)
	ctx := t.Context()

	in := &sdk.CreateApplicationInput{
		Name:      aws.String("it app"),
		Namespace: aws.String("it-app-ns"),
		ApplicationSourceConfig: &types.ApplicationSourceConfig{
			ExternalUrlConfig: &types.ExternalUrlConfig{
				AccessUrl:       aws.String("https://example.com"),
				ApprovedOrigins: []string{"https://example.com"},
			},
		},
		Permissions: []string{"User.Details.View"},
		Tags:        map[string]string{"env": "it"},
	}

	created, err := client.CreateApplication(ctx, in)
	require.NoError(t, err)

	dup := *in
	dup.ClientToken = aws.String("another-token")

	_, err = client.CreateApplication(ctx, &dup)
	assert.Equal(t, "DuplicateResourceException", awsErrorCode(err))

	got, err := client.GetApplication(ctx, &sdk.GetApplicationInput{Arn: created.Arn})
	require.NoError(t, err)
	assert.Equal(t, "it-app-ns", aws.ToString(got.Namespace))
	assert.Equal(t, map[string]string{"env": "it"}, got.Tags)

	_, err = client.UpdateApplication(ctx, &sdk.UpdateApplicationInput{
		Arn: created.Arn, Description: aws.String("updated"),
	})
	require.NoError(t, err)

	got, err = client.GetApplication(ctx, &sdk.GetApplicationInput{Arn: created.Arn})
	require.NoError(t, err)
	assert.Equal(t, "updated", aws.ToString(got.Description))

	list, err := client.ListApplications(ctx, &sdk.ListApplicationsInput{})
	require.NoError(t, err)
	assert.NotEmpty(t, list.Applications)

	_, err = client.TagResource(ctx, &sdk.TagResourceInput{
		ResourceArn: created.Arn, Tags: map[string]string{"more": "1"},
	})
	require.NoError(t, err)

	tags, err := client.ListTagsForResource(ctx, &sdk.ListTagsForResourceInput{ResourceArn: created.Arn})
	require.NoError(t, err)
	assert.Equal(t, "1", tags.Tags["more"])

	_, err = client.UntagResource(ctx, &sdk.UntagResourceInput{ResourceArn: created.Arn, TagKeys: []string{"more"}})
	require.NoError(t, err)

	_, err = client.DeleteApplication(ctx, &sdk.DeleteApplicationInput{Arn: created.Id})
	require.NoError(t, err)

	_, err = client.GetApplication(ctx, &sdk.GetApplicationInput{Arn: created.Id})
	assert.Equal(t, "ResourceNotFoundException", awsErrorCode(err))
}

func TestIntegration_AppIntegrations_DataIntegration(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	client := createAppIntegrationsClient(t)
	ctx := t.Context()

	key, err := createKMSClient(t).CreateKey(ctx, &kmssdk.CreateKeyInput{})
	require.NoError(t, err)

	keyID := key.KeyMetadata.KeyId

	created, err := client.CreateDataIntegration(ctx, &sdk.CreateDataIntegrationInput{
		Name:      aws.String("it-data-integration"),
		KmsKey:    keyID,
		SourceURI: aws.String("Salesforce://AppFlow/it"),
		ScheduleConfig: &types.ScheduleConfiguration{
			ScheduleExpression: aws.String("rate(1 hour)"),
			FirstExecutionFrom: aws.String("2026-01-01"),
			Object:             aws.String("Account"),
		},
	})
	require.NoError(t, err)

	_, err = client.CreateDataIntegration(ctx, &sdk.CreateDataIntegrationInput{
		ClientToken: aws.String("another-token"),
		Name:        aws.String("it-data-integration"),
		KmsKey:      keyID,
		SourceURI:   aws.String("Salesforce://AppFlow/it"),
	})
	assert.Equal(t, "DuplicateResourceException", awsErrorCode(err))

	got, err := client.GetDataIntegration(ctx, &sdk.GetDataIntegrationInput{Identifier: created.Name})
	require.NoError(t, err)
	assert.Equal(t, aws.ToString(created.Arn), aws.ToString(got.Arn))

	_, err = client.UpdateDataIntegration(ctx, &sdk.UpdateDataIntegrationInput{
		Identifier: created.Id, Description: aws.String("d2"),
	})
	require.NoError(t, err)

	list, err := client.ListDataIntegrations(ctx, &sdk.ListDataIntegrationsInput{})
	require.NoError(t, err)
	assert.NotEmpty(t, list.DataIntegrations)

	_, err = client.DeleteDataIntegration(ctx, &sdk.DeleteDataIntegrationInput{DataIntegrationIdentifier: created.Id})
	require.NoError(t, err)

	_, err = client.GetDataIntegration(ctx, &sdk.GetDataIntegrationInput{Identifier: created.Id})
	assert.Equal(t, "ResourceNotFoundException", awsErrorCode(err))
}

func TestIntegration_AppIntegrations_EventIntegration(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	client := createAppIntegrationsClient(t)
	ctx := t.Context()

	created, err := client.CreateEventIntegration(ctx, &sdk.CreateEventIntegrationInput{
		Name:           aws.String("it-event-integration"),
		EventBridgeBus: aws.String("default"),
		EventFilter:    &types.EventFilter{Source: aws.String("aws.partner/it/source")},
	})
	require.NoError(t, err)

	got, err := client.GetEventIntegration(ctx, &sdk.GetEventIntegrationInput{Name: aws.String("it-event-integration")})
	require.NoError(t, err)
	assert.Equal(t, aws.ToString(created.EventIntegrationArn), aws.ToString(got.EventIntegrationArn))

	_, err = client.UpdateEventIntegration(ctx, &sdk.UpdateEventIntegrationInput{
		Name: aws.String("it-event-integration"), Description: aws.String("d2"),
	})
	require.NoError(t, err)

	list, err := client.ListEventIntegrations(ctx, &sdk.ListEventIntegrationsInput{})
	require.NoError(t, err)
	assert.NotEmpty(t, list.EventIntegrations)

	_, err = client.DeleteEventIntegration(
		ctx,
		&sdk.DeleteEventIntegrationInput{Name: aws.String("it-event-integration")},
	)
	require.NoError(t, err)

	_, err = client.GetEventIntegration(ctx, &sdk.GetEventIntegrationInput{Name: aws.String("it-event-integration")})
	assert.Equal(t, "ResourceNotFoundException", awsErrorCode(err))
}
