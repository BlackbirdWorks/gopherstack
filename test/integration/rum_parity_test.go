package integration_test

import (
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	cwlogssdk "github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"
	awsrum "github.com/aws/aws-sdk-go-v2/service/rum"
	"github.com/aws/aws-sdk-go-v2/service/rum/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIntegration_RUM_AppMonitorEventsAndPolicy(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	ctx := t.Context()
	client := awsrum.NewFromConfig(newSDKConfig(t), func(o *awsrum.Options) { o.BaseEndpoint = aws.String(endpoint) })
	name := aws.String("it-rum-web")

	created, err := client.CreateAppMonitor(ctx, &awsrum.CreateAppMonitorInput{
		Name: name, Domain: aws.String("example.com"), CwLogEnabled: aws.Bool(true),
		Tags: map[string]string{"env": "it"},
	})
	require.NoError(t, err)

	id := aws.ToString(created.Id)

	_, err = client.CreateAppMonitor(ctx, &awsrum.CreateAppMonitorInput{Name: name, Domain: aws.String("example.com")})
	assert.Equal(t, "ConflictException", awsErrorCode(err))

	got, err := client.GetAppMonitor(ctx, &awsrum.GetAppMonitorInput{Name: name})
	require.NoError(t, err)
	assert.Equal(t, types.StateEnumCreated, got.AppMonitor.State)

	group := "/aws/vendedlogs/RUMService_it-rum-web" + id[:8]
	assert.Equal(t, group, aws.ToString(got.AppMonitor.DataStorage.CwLog.CwLogGroup))

	now := time.Now()

	_, err = client.PutRumEvents(ctx, &awsrum.PutRumEventsInput{
		Id: aws.String(id), BatchId: aws.String("batch-1"),
		AppMonitorDetails: &types.AppMonitorDetails{Id: aws.String(id), Name: name, Version: aws.String("1.0.0")},
		UserDetails:       &types.UserDetails{SessionId: aws.String("sess-1"), UserId: aws.String("user-1")},
		RumEvents: []types.RumEvent{{
			Id: aws.String("e1"), Type: aws.String("com.amazon.rum.performance_navigation_event"),
			Timestamp: &now, Details: aws.String(`{"duration":1500}`),
			Metadata: aws.String(`{"browserName":"Chrome","pageId":"/home"}`),
		}},
	})
	require.NoError(t, err)

	data, err := client.GetAppMonitorData(ctx, &awsrum.GetAppMonitorDataInput{
		Name: name, TimeRange: &types.TimeRange{After: now.Add(-time.Hour).Unix()},
	})
	require.NoError(t, err)
	assert.Len(t, data.Events, 1)

	active, err := client.GetAppMonitor(ctx, &awsrum.GetAppMonitorInput{Name: name})
	require.NoError(t, err)
	assert.Equal(t, types.StateEnumActive, active.AppMonitor.State)

	logs, err := createCloudWatchLogsClient(t).DescribeLogGroups(ctx, &cwlogssdk.DescribeLogGroupsInput{
		LogGroupNamePrefix: aws.String(group),
	})
	require.NoError(t, err)
	assert.Len(t, logs.LogGroups, 1)

	_, err = client.GetResourcePolicy(ctx, &awsrum.GetResourcePolicyInput{Name: name})
	assert.Equal(t, "PolicyNotFoundException", awsErrorCode(err))

	_, err = client.PutResourcePolicy(
		ctx,
		&awsrum.PutResourcePolicyInput{Name: name, PolicyDocument: aws.String("nope")},
	)
	assert.Equal(t, "MalformedPolicyDocumentException", awsErrorCode(err))

	policy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*",` +
		`"Action":"rum:PutRumEvents","Resource":"*"}]}`
	_, err = client.PutResourcePolicy(
		ctx,
		&awsrum.PutResourcePolicyInput{Name: name, PolicyDocument: aws.String(policy)},
	)
	require.NoError(t, err)

	pol, err := client.GetResourcePolicy(ctx, &awsrum.GetResourcePolicyInput{Name: name})
	require.NoError(t, err)
	assert.JSONEq(t, policy, aws.ToString(pol.PolicyDocument))

	_, err = client.PutRumMetricsDestination(ctx, &awsrum.PutRumMetricsDestinationInput{
		AppMonitorName: name, Destination: types.MetricDestinationCloudWatch,
	})
	require.NoError(t, err)

	defs, err := client.BatchCreateRumMetricDefinitions(ctx, &awsrum.BatchCreateRumMetricDefinitionsInput{
		AppMonitorName: name, Destination: types.MetricDestinationCloudWatch,
		MetricDefinitions: []types.MetricDefinitionRequest{
			{Name: aws.String("PageLoad"), Namespace: aws.String("shop"), UnitLabel: aws.String("Count")},
		},
	})
	require.NoError(t, err)
	assert.Len(t, defs.MetricDefinitions, 1)

	listed, err := client.BatchGetRumMetricDefinitions(ctx, &awsrum.BatchGetRumMetricDefinitionsInput{
		AppMonitorName: name, Destination: types.MetricDestinationCloudWatch,
	})
	require.NoError(t, err)
	assert.NotEmpty(t, listed.MetricDefinitions)

	_, err = client.UpdateAppMonitor(ctx, &awsrum.UpdateAppMonitorInput{Name: name, Domain: aws.String("example.org")})
	require.NoError(t, err)

	tags, err := client.ListTagsForResource(
		ctx,
		&awsrum.ListTagsForResourceInput{
			ResourceArn: aws.String("arn:aws:rum:us-east-1:000000000000:appmonitor/it-rum-web"),
		},
	)
	require.NoError(t, err)
	assert.Equal(t, "it", tags.Tags["env"])

	list, err := client.ListAppMonitors(ctx, &awsrum.ListAppMonitorsInput{})
	require.NoError(t, err)
	assert.NotEmpty(t, list.AppMonitorSummaries)

	_, err = client.DeleteAppMonitor(ctx, &awsrum.DeleteAppMonitorInput{Name: name})
	require.NoError(t, err)

	_, err = client.GetAppMonitor(ctx, &awsrum.GetAppMonitorInput{Name: name})
	assert.Equal(t, "ResourceNotFoundException", awsErrorCode(err))
}
