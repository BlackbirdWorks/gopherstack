package ecs

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func overrideFixture(t *testing.T, r TaskRunner) (*InMemoryBackend, *Task, *TaskDefinition) {
	t.Helper()

	b := NewInMemoryBackend("123456789012", "us-west-2", r)
	t.Cleanup(b.Close)

	_, err := b.RegisterContainerInstance("default", "i-effective1")
	require.NoError(t, err)

	td, err := b.RegisterTaskDefinition(RegisterTaskDefinitionInput{
		Family: "effective", Memory: "512",
		ContainerDefinitions: []ContainerDefinition{{Name: "app", Image: "nginx", Memory: 256}},
	})
	require.NoError(t, err)

	mem := 64
	tasks, failures, err := b.RunTask(RunTaskInput{
		TaskDefinition: td.TaskDefinitionArn, LaunchType: "EC2",
		Overrides: &TaskOverride{Memory: "128", ContainerOverrides: []ContainerOverride{{Name: "app", Memory: &mem}}},
	})
	require.NoError(t, err)
	require.Empty(t, failures)
	require.Len(t, tasks, 1)
	b.awaitLaunches()

	task, ok := b.tasks.Get(tasks[0].TaskArn)
	require.True(t, ok)

	return b, task, td
}

func TestDelayedLaunchUsesEffectiveDefinition(t *testing.T) {
	t.Parallel()

	tests := []struct {
		resume func(t *testing.T, b *InMemoryBackend, task *Task)
		name   string
	}{
		{name: "placed after waiting for capacity", resume: func(t *testing.T, b *InMemoryBackend, task *Task) {
			t.Helper()

			b.mu.Lock("test")
			task.AwaitingCapacity = true
			task.LastStatus = statusProvisioning
			b.mu.Unlock()

			b.placeAwaitingTasks()
		}},
		{name: "resumed after restore", resume: func(t *testing.T, b *InMemoryBackend, task *Task) {
			t.Helper()

			b.mu.Lock("test")
			task.LastStatus = statusProvisioning
			b.mu.Unlock()

			b.resumeRestoredLaunches()
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := &tdCapturingRunner{}
			b, task, td := overrideFixture(t, r)

			r.mu.Lock()
			r.td = nil
			r.mu.Unlock()

			tt.resume(t, b, task)
			b.awaitLaunches()

			r.mu.Lock()
			defer r.mu.Unlock()

			require.NotNil(t, r.td, "the launch must reach the runner")
			assert.Equal(t, 64, r.td.ContainerDefinitions[0].Memory)
			assert.Equal(t, 256, td.ContainerDefinitions[0].Memory, "the registered definition is untouched")
		})
	}
}

func TestRunTaskRejectsNegativeContainerSizeOverrides(t *testing.T) {
	t.Parallel()

	neg := -256
	zero := 0

	tests := []struct {
		name    string
		ov      ContainerOverride
		wantErr bool
	}{
		{name: "negative cpu", ov: ContainerOverride{Name: "app", CPU: &neg}, wantErr: true},
		{name: "negative memory", ov: ContainerOverride{Name: "app", Memory: &neg}, wantErr: true},
		{name: "zero is allowed", ov: ContainerOverride{Name: "app", CPU: &zero, Memory: &zero}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			td := &TaskDefinition{
				ContainerDefinitions: []ContainerDefinition{{Name: "app", Image: "nginx", Memory: 256}},
			}

			err := validateRunTaskSize(td, RunTaskInput{
				Overrides: &TaskOverride{ContainerOverrides: []ContainerOverride{tt.ov}},
			}, "EC2")

			if tt.wantErr {
				require.ErrorIs(t, err, ErrInvalidParameter)

				return
			}

			require.NoError(t, err)
		})
	}
}
