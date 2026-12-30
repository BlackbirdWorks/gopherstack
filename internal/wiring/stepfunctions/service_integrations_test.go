package stepfunctions

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/config"
	ecsbackend "github.com/blackbirdworks/gopherstack/services/ecs"
	ebbackend "github.com/blackbirdworks/gopherstack/services/eventbridge"
	gluebackend "github.com/blackbirdworks/gopherstack/services/glue"
	sfnbackend "github.com/blackbirdworks/gopherstack/services/stepfunctions"
)

// TestWireStepFunctionsServiceIntegrations_ECSGlueEventBridge exercises the exact
// composition-root wiring cli.go's initializeServices performs (wireServiceIntegrations)
// against REAL ECS, Glue, and EventBridge backends — not test doubles — proving that Step Functions
// Task states with ECS RunTask, Glue StartJobRun, and EventBridge PutEvents resources actually reach
// those backends, instead of failing with *IntegrationNotConfigured as they did before
// SetECSIntegration/SetGlueIntegration/SetEventBridgeIntegration were wired in the running binary.
func TestWireStepFunctionsServiceIntegrations_ECSGlueEventBridge(t *testing.T) {
	t.Parallel()

	sfnBk := sfnbackend.NewInMemoryBackendWithConfig(config.DefaultAccountID, config.DefaultRegion)
	sfnH := sfnbackend.NewHandler(sfnBk)

	ecsBk := ecsbackend.NewInMemoryBackend(config.DefaultAccountID, config.DefaultRegion, nil)
	ecsH := ecsbackend.NewHandler(ecsBk)

	glueBk := gluebackend.NewInMemoryBackend(config.DefaultAccountID, config.DefaultRegion)
	glueH := gluebackend.NewHandler(glueBk)

	ebBk := ebbackend.NewInMemoryBackendWithConfig(config.DefaultAccountID, config.DefaultRegion)
	ebH := ebbackend.NewHandler(ebBk)

	// This is the exact call cli.go's initializeServices makes (sqs/sns/ddb/s3 omitted:
	// not under test here).
	wireServiceIntegrations(sfnH, nil, nil, nil, ecsH, glueH, ebH, nil)

	ctx := context.Background()

	t.Run("ECS RunTask", func(t *testing.T) {
		t.Parallel()

		_, err := ecsBk.RegisterTaskDefinition(ecsbackend.RegisterTaskDefinitionInput{
			Family: "wiring-td",
			ContainerDefinitions: []ecsbackend.ContainerDefinition{
				{Name: "c", Image: "busybox"},
			},
		})
		require.NoError(t, err)

		def := `{"StartAt":"T","States":{"T":{"Type":"Task","Resource":"arn:aws:states:::ecs:runTask","End":true}}}`
		sm, err := sfnBk.CreateStateMachine(ctx, "sfn-ecs-wiring", def, "arn:role", "STANDARD")
		require.NoError(t, err)

		exec, err := sfnBk.StartExecution(
			sm.StateMachineArn, "exec-ecs",
			`{"TaskDefinition":"wiring-td","Cluster":"default","Count":1}`,
		)
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			desc, descErr := sfnBk.DescribeExecution(exec.ExecutionArn)

			return descErr == nil && desc.Status != "RUNNING"
		}, 5*time.Second, 50*time.Millisecond)

		desc, err := sfnBk.DescribeExecution(exec.ExecutionArn)
		require.NoError(t, err)
		require.Equal(t, "SUCCEEDED", desc.Status,
			"ECS Task state must have reached the real ECS backend via SetECSIntegration; cause=%s", desc.Cause)
		assert.Contains(t, desc.Output, "Tasks")

		tasks, err := ecsBk.ListTasks("default")
		require.NoError(t, err)
		assert.NotEmpty(t, tasks, "RunTask must have created a real ECS task")
	})

	t.Run("Glue StartJobRun", func(t *testing.T) {
		t.Parallel()

		_, err := glueBk.CreateJob(gluebackend.Job{
			Name:    "wiring-job",
			Role:    "arn:role",
			Command: gluebackend.JobCommand{Name: "glueetl"},
		})
		require.NoError(t, err)

		def := `{"StartAt":"T","States":{"T":{"Type":"Task","Resource":"arn:aws:states:::glue:startJobRun","End":true}}}`
		sm, err := sfnBk.CreateStateMachine(ctx, "sfn-glue-wiring", def, "arn:role", "STANDARD")
		require.NoError(t, err)

		exec, err := sfnBk.StartExecution(sm.StateMachineArn, "exec-glue", `{"JobName":"wiring-job"}`)
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			desc, descErr := sfnBk.DescribeExecution(exec.ExecutionArn)

			return descErr == nil && desc.Status != "RUNNING"
		}, 5*time.Second, 50*time.Millisecond)

		desc, err := sfnBk.DescribeExecution(exec.ExecutionArn)
		require.NoError(t, err)
		require.Equal(t, "SUCCEEDED", desc.Status,
			"Glue Task state must have reached the real Glue backend via SetGlueIntegration; cause=%s", desc.Cause)
		assert.Contains(t, desc.Output, "JobRunId")
	})

	t.Run("EventBridge PutEvents", func(t *testing.T) {
		t.Parallel()

		def := `{"StartAt":"T","States":{"T":{"Type":"Task","Resource":"arn:aws:states:::events:putEvents","End":true}}}`
		sm, err := sfnBk.CreateStateMachine(ctx, "sfn-eb-wiring", def, "arn:role", "STANDARD")
		require.NoError(t, err)

		input := `{"Entries":[{"Source":"wiring.test","DetailType":"Wiring","Detail":"{}"}]}`
		exec, err := sfnBk.StartExecution(sm.StateMachineArn, "exec-eb", input)
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			desc, descErr := sfnBk.DescribeExecution(exec.ExecutionArn)

			return descErr == nil && desc.Status != "RUNNING"
		}, 5*time.Second, 50*time.Millisecond)

		desc, err := sfnBk.DescribeExecution(exec.ExecutionArn)
		require.NoError(t, err)
		require.Equal(t, "SUCCEEDED", desc.Status,
			"EventBridge Task state must have reached the real EventBridge backend via "+
				"SetEventBridgeIntegration; cause=%s", desc.Cause)

		log := ebBk.GetEventLog(ctx)
		found := false
		for _, e := range log {
			if e.Source == "wiring.test" {
				found = true

				break
			}
		}
		assert.True(t, found, "PutEvents must have reached the real EventBridge backend")
	})
}
