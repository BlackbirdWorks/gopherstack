package ecs_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ecssdk "github.com/aws/aws-sdk-go-v2/service/ecs"
	ecstypes "github.com/aws/aws-sdk-go-v2/service/ecs/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStartTask_SharesRunTaskPlacement(t *testing.T) {
	t.Parallel()

	tests := []struct {
		managed     *ecstypes.TaskManagedEBSVolumeConfiguration
		name        string
		family      string
		wantVolumes int
	}{
		{name: "containers built", family: "plain"},
		{
			name:   "managed ebs volume",
			family: "ebs",
			managed: &ecstypes.TaskManagedEBSVolumeConfiguration{
				RoleArn: aws.String("arn:aws:iam::000000000000:role/infra"), SizeInGiB: aws.Int32(20),
			},
			wantVolumes: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client, fake := ebsTestEnv(t, true)

			list, err := client.ListContainerInstances(t.Context(), &ecssdk.ListContainerInstancesInput{})
			require.NoError(t, err)
			require.Len(t, list.ContainerInstanceArns, 1)

			_, err = client.RegisterTaskDefinition(t.Context(), &ecssdk.RegisterTaskDefinitionInput{
				Family:      aws.String("plain"),
				NetworkMode: ecstypes.NetworkModeBridge,
				ContainerDefinitions: []ecstypes.ContainerDefinition{{
					Name:      aws.String("app"),
					Image:     aws.String("busybox"),
					Essential: aws.Bool(true),
					Memory:    aws.Int32(64),
				}},
			})
			require.NoError(t, err)

			in := &ecssdk.StartTaskInput{
				TaskDefinition:     aws.String(tt.family),
				ContainerInstances: list.ContainerInstanceArns,
			}
			if tt.managed != nil {
				in.VolumeConfigurations = ebsConfig(tt.managed)
			}

			out, err := client.StartTask(t.Context(), in)
			require.NoError(t, err)
			require.Empty(t, out.Failures)
			require.Len(t, out.Tasks, 1)

			desc, err := client.DescribeTasks(t.Context(), &ecssdk.DescribeTasksInput{
				Tasks: []string{aws.ToString(out.Tasks[0].TaskArn)},
			})
			require.NoError(t, err)
			require.Len(t, desc.Tasks, 1)

			assert.Len(t, desc.Tasks[0].Containers, 1)
			assert.Equal(t, list.ContainerInstanceArns[0], aws.ToString(desc.Tasks[0].ContainerInstanceArn))
			assert.Len(t, fake.specs, tt.wantVolumes)
		})
	}
}

func TestStartTask_Errors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		in       *ecssdk.StartTaskInput
		name     string
		wantCode string
	}{
		{
			name: "unknown cluster",
			in: &ecssdk.StartTaskInput{
				Cluster: aws.String("nope"), TaskDefinition: aws.String("ebs"), ContainerInstances: []string{"ci"},
			},
			wantCode: "ClusterNotFoundException",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client, _ := ebsTestEnv(t, true)

			_, err := client.StartTask(t.Context(), tt.in)
			require.Error(t, err)

			var apiErr smithy.APIError

			require.ErrorAs(t, err, &apiErr)
			assert.Equal(t, tt.wantCode, apiErr.ErrorCode())
		})
	}
}

func TestTaskSizeSumRule(t *testing.T) {
	t.Parallel()

	tests := []struct {
		overrides *ecstypes.TaskOverride
		name      string
		wantMsg   string
	}{
		{name: "fits"},
		{
			name: "container memory override above task",
			overrides: &ecstypes.TaskOverride{ContainerOverrides: []ecstypes.ContainerOverride{
				{Name: aws.String("app"), Memory: aws.Int32(1024)},
			}},
			wantMsg: "greater than for the task",
		},
		{
			name: "container cpu override above task",
			overrides: &ecstypes.TaskOverride{ContainerOverrides: []ecstypes.ContainerOverride{
				{Name: aws.String("app"), Cpu: aws.Int32(2048)},
			}},
			wantMsg: "sum of the container 'cpu' settings",
		},
		{
			name:      "task memory override below containers",
			overrides: &ecstypes.TaskOverride{Memory: aws.String("64")},
			wantMsg:   "greater than for the task",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client, _ := ebsTestEnv(t, false)

			_, err := client.RegisterTaskDefinition(t.Context(), &ecssdk.RegisterTaskDefinitionInput{
				Family: aws.String("sized"), NetworkMode: ecstypes.NetworkModeBridge,
				Cpu: aws.String("256"), Memory: aws.String("512"),
				ContainerDefinitions: []ecstypes.ContainerDefinition{{
					Name: aws.String("app"), Image: aws.String("busybox"), Essential: aws.Bool(true),
					Memory: aws.Int32(128), Cpu: 128,
				}},
			})
			require.NoError(t, err)

			list, err := client.ListContainerInstances(t.Context(), &ecssdk.ListContainerInstancesInput{})
			require.NoError(t, err)

			_, runErr := client.RunTask(t.Context(), &ecssdk.RunTaskInput{
				TaskDefinition: aws.String("sized"), LaunchType: ecstypes.LaunchTypeEc2, Overrides: tt.overrides,
			})
			_, startErr := client.StartTask(t.Context(), &ecssdk.StartTaskInput{
				TaskDefinition: aws.String("sized"), ContainerInstances: list.ContainerInstanceArns,
				Overrides: tt.overrides,
			})

			for _, err := range []error{runErr, startErr} {
				if tt.wantMsg == "" {
					require.NoError(t, err)

					continue
				}

				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantMsg)
				assert.Contains(t, err.Error(), "InvalidParameterException")
			}
		})
	}
}
