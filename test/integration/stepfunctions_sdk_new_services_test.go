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

func TestIntegration_StepFunctions_AwsSDKBeyondInitialServices(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	tests := []struct {
		name     string
		resource string
		contains string
	}{
		{
			name: "resourcegroups", resource: "arn:aws:states:::aws-sdk:resourcegroups:listGroups",
			contains: "GroupIdentifiers",
		},
		{name: "servicequotas", resource: "arn:aws:states:::aws-sdk:servicequotas:listServices", contains: "Services"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := createStepFunctionsClient(t)
			ctx := t.Context()
			suffix := uuid.NewString()[:8]

			def := `{"StartAt":"Call","States":{"Call":{"Type":"Task","Resource":"` + tt.resource +
				`","Parameters":{},"End":true}}}`

			sm, err := client.CreateStateMachine(ctx, &sfnsdk.CreateStateMachineInput{
				Name: aws.String("sdk-new-" + tt.name + "-" + suffix), Definition: aws.String(def),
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
				d, descErr := client.DescribeExecution(
					ctx,
					&sfnsdk.DescribeExecutionInput{ExecutionArn: exec.ExecutionArn},
				)

				return descErr == nil && d.Status != sfntypes.ExecutionStatusRunning
			}, 60*time.Second, 250*time.Millisecond)

			d, err := client.DescribeExecution(ctx, &sfnsdk.DescribeExecutionInput{ExecutionArn: exec.ExecutionArn})
			require.NoError(t, err)
			assert.Equal(t, sfntypes.ExecutionStatusSucceeded, d.Status, aws.ToString(d.Cause))
			assert.Contains(t, aws.ToString(d.Output), tt.contains)
		})
	}
}
