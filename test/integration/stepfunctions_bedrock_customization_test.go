package integration_test

import (
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	sfnsdk "github.com/aws/aws-sdk-go-v2/service/sfn"
	sfntypes "github.com/aws/aws-sdk-go-v2/service/sfn/types"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIntegration_StepFunctions_BedrockCustomizationJobSync(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	client := createStepFunctionsClient(t)
	ctx := t.Context()
	suffix := uuid.NewString()[:8]

	def := `{"StartAt":"Train","States":{"Train":{"Type":"Task",
		"Resource":"arn:aws:states:::bedrock:createModelCustomizationJob.sync",
		"Parameters":{"JobName":"sfn-job-` + suffix + `","CustomModelName":"sfn-model-` + suffix + `",
		"RoleArn":"arn:aws:iam::000000000000:role/bedrock",
		"BaseModelIdentifier":"amazon.titan-text-lite-v1",
		"TrainingDataConfig":{"S3Uri":"s3://bucket/train.jsonl"},
		"OutputDataConfig":{"S3Uri":"s3://bucket/out/"}},"End":true}}}`

	sm, err := client.CreateStateMachine(ctx, &sfnsdk.CreateStateMachineInput{
		Name: aws.String("bedrock-sync-" + suffix), Definition: aws.String(def),
		RoleArn: aws.String("arn:aws:iam::000000000000:role/test"), Type: sfntypes.StateMachineTypeStandard,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanupCtx, cancel := cleanupContext(t)
		defer cancel()

		_, _ = client.DeleteStateMachine(cleanupCtx, &sfnsdk.DeleteStateMachineInput{
			StateMachineArn: sm.StateMachineArn,
		})
	})

	exec, err := client.StartExecution(ctx, &sfnsdk.StartExecutionInput{StateMachineArn: sm.StateMachineArn})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		d, descErr := client.DescribeExecution(ctx, &sfnsdk.DescribeExecutionInput{ExecutionArn: exec.ExecutionArn})

		return descErr == nil && d.Status != sfntypes.ExecutionStatusRunning
	}, 60*time.Second, 250*time.Millisecond)

	d, err := client.DescribeExecution(ctx, &sfnsdk.DescribeExecutionInput{ExecutionArn: exec.ExecutionArn})
	require.NoError(t, err)
	assert.Equal(t, sfntypes.ExecutionStatusSucceeded, d.Status, aws.ToString(d.Cause))
	assert.Contains(t, aws.ToString(d.Output), "Completed")
}
