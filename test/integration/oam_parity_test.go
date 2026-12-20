package integration_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	oamsdk "github.com/aws/aws-sdk-go-v2/service/oam"
	oamtypes "github.com/aws/aws-sdk-go-v2/service/oam/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const oamAllowPolicy = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow",` +
	`"Principal":{"AWS":"000000000000"},"Action":["oam:CreateLink","oam:UpdateLink"],"Resource":"*"}]}`

func TestIntegration_OAM_SinkAndLinkLifecycle(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	client := oamsdk.NewFromConfig(newSDKConfig(t), func(o *oamsdk.Options) { o.BaseEndpoint = aws.String(endpoint) })
	ctx := t.Context()

	sink, err := client.CreateSink(ctx, &oamsdk.CreateSinkInput{
		Name: aws.String("it-sink"), Tags: map[string]string{"env": "it"},
	})
	require.NoError(t, err)

	got, err := client.GetSink(ctx, &oamsdk.GetSinkInput{Identifier: sink.Arn, IncludeTags: aws.Bool(true)})
	require.NoError(t, err)
	assert.Equal(t, "it", got.Tags["env"])

	list, err := client.ListSinks(ctx, &oamsdk.ListSinksInput{})
	require.NoError(t, err)
	assert.NotEmpty(t, list.Items)

	_, err = client.CreateLink(ctx, &oamsdk.CreateLinkInput{
		LabelTemplate:  aws.String("it-$AccountName"),
		ResourceTypes:  []oamtypes.ResourceType{"AWS::CloudWatch::Metric"},
		SinkIdentifier: sink.Arn,
	})
	assert.NotEmpty(t, awsErrorCode(err), "link without a sink policy must be refused")

	_, err = client.PutSinkPolicy(
		ctx,
		&oamsdk.PutSinkPolicyInput{SinkIdentifier: sink.Arn, Policy: aws.String(oamAllowPolicy)},
	)
	require.NoError(t, err)

	pol, err := client.GetSinkPolicy(ctx, &oamsdk.GetSinkPolicyInput{SinkIdentifier: sink.Arn})
	require.NoError(t, err)
	assert.JSONEq(t, oamAllowPolicy, aws.ToString(pol.Policy))

	link, err := client.CreateLink(ctx, &oamsdk.CreateLinkInput{
		LabelTemplate:  aws.String("it-$AccountName"),
		ResourceTypes:  []oamtypes.ResourceType{"AWS::CloudWatch::Metric", "AWS::Logs::LogGroup"},
		SinkIdentifier: sink.Arn,
		LinkConfiguration: &oamtypes.LinkConfiguration{
			MetricConfiguration: &oamtypes.MetricConfiguration{Filter: aws.String("Namespace IN ('AWS/EC2')")},
		},
	})
	require.NoError(t, err)
	assert.Equal(t, aws.ToString(sink.Arn), aws.ToString(link.SinkArn))

	attached, err := client.ListAttachedLinks(ctx, &oamsdk.ListAttachedLinksInput{SinkIdentifier: sink.Arn})
	require.NoError(t, err)
	require.Len(t, attached.Items, 1)

	upd, err := client.UpdateLink(ctx, &oamsdk.UpdateLinkInput{
		Identifier: link.Arn, ResourceTypes: []oamtypes.ResourceType{"AWS::CloudWatch::Metric"},
	})
	require.NoError(t, err)
	assert.Len(t, upd.ResourceTypes, 1)

	_, err = client.TagResource(ctx, &oamsdk.TagResourceInput{ResourceArn: link.Arn, Tags: map[string]string{"a": "b"}})
	require.NoError(t, err)

	tags, err := client.ListTagsForResource(ctx, &oamsdk.ListTagsForResourceInput{ResourceArn: link.Arn})
	require.NoError(t, err)
	assert.Equal(t, "b", tags.Tags["a"])

	_, err = client.DeleteSink(ctx, &oamsdk.DeleteSinkInput{Identifier: sink.Arn})
	assert.NotEmpty(t, awsErrorCode(err), "sink with a link cannot be deleted")

	_, err = client.DeleteLink(ctx, &oamsdk.DeleteLinkInput{Identifier: link.Arn})
	require.NoError(t, err)

	_, err = client.DeleteSink(ctx, &oamsdk.DeleteSinkInput{Identifier: sink.Arn})
	require.NoError(t, err)

	_, err = client.GetSink(ctx, &oamsdk.GetSinkInput{Identifier: sink.Arn})
	assert.Equal(t, "ResourceNotFoundException", awsErrorCode(err))
}
