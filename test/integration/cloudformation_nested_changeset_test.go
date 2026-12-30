package integration_test

import (
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	cloudformationsdk "github.com/aws/aws-sdk-go-v2/service/cloudformation"
	cfntypes "github.com/aws/aws-sdk-go-v2/service/cloudformation/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestIntegration_CloudFormation_NestedChangeSet drives IncludeNestedStacks change sets and a nested stack
// update through the real SDK.
func TestIntegration_CloudFormation_NestedChangeSet(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	ctx := t.Context()
	client := createCloudFormationClient(t)
	id := cfnStackID()
	name := "integ-nested-" + id
	logical := "Nested" + id

	nested := func(child string) string {
		return `{"Resources":{"` + logical + `":{"Type":"AWS::CloudFormation::Stack","Properties":{"TemplateBody":` +
			`"` + child + `"}}}}`
	}

	const (
		v1 = `{\"Resources\":{\"Topic\":{\"Type\":\"AWS::SNS::Topic\"}}}`
		v2 = `{\"Resources\":{\"Topic\":{\"Type\":\"AWS::SNS::Topic\"},\"Second\":{\"Type\":\"AWS::SNS::Topic\"}}}`
	)

	_, err := client.CreateStack(ctx, &cloudformationsdk.CreateStackInput{
		StackName: aws.String(name), TemplateBody: aws.String(nested(v1)),
	})
	require.NoError(t, err)
	waitStackCreated(t, client, name)

	created, err := client.CreateChangeSet(ctx, &cloudformationsdk.CreateChangeSetInput{
		StackName: aws.String(name), ChangeSetName: aws.String("cs"), TemplateBody: aws.String(nested(v2)),
		IncludeNestedStacks: aws.Bool(true),
	})
	require.NoError(t, err)

	root, err := client.DescribeChangeSet(ctx, &cloudformationsdk.DescribeChangeSetInput{ChangeSetName: created.Id})
	require.NoError(t, err)
	assert.True(t, aws.ToBool(root.IncludeNestedStacks))
	require.Len(t, root.Changes, 1)

	nestedID := aws.ToString(root.Changes[0].ResourceChange.ChangeSetId)
	require.NotEmpty(t, nestedID)

	child, err := client.DescribeChangeSet(
		ctx,
		&cloudformationsdk.DescribeChangeSetInput{ChangeSetName: aws.String(nestedID)},
	)
	require.NoError(t, err)
	assert.Equal(t, aws.ToString(created.Id), aws.ToString(child.ParentChangeSetId))
	assert.Equal(t, aws.ToString(created.Id), aws.ToString(child.RootChangeSetId))

	_, err = client.ExecuteChangeSet(ctx, &cloudformationsdk.ExecuteChangeSetInput{ChangeSetName: created.Id})
	require.NoError(t, err)
	waitStackUpdated(t, client, name)

	require.Eventually(t, func() bool {
		out, derr := client.DescribeChangeSet(ctx, &cloudformationsdk.DescribeChangeSetInput{
			ChangeSetName: aws.String(nestedID),
		})

		return derr == nil && out.ExecutionStatus == cfntypes.ExecutionStatusExecuteComplete
	}, 30*time.Second, 200*time.Millisecond)

	res, err := client.DescribeStackResources(ctx, &cloudformationsdk.DescribeStackResourcesInput{
		StackName: child.StackName,
	})
	require.NoError(t, err)
	assert.Len(t, res.StackResources, 2)
}
