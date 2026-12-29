package ecs

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// settleTasks waits for every launch to finish and returns the tasks' current state.
func settleTasks(t *testing.T, b *InMemoryBackend, tasks []Task) []Task {
	t.Helper()
	b.awaitLaunches()

	out := make([]Task, 0, len(tasks))

	for _, task := range tasks {
		got, _, err := b.DescribeTasks(clusterKey(clusterFromTaskARN(task.TaskArn)), []string{task.TaskArn})
		require.NoError(t, err)
		require.Len(t, got, 1)

		out = append(out, got[0])
	}

	return out
}

// gateRunner is a TaskRunner whose launch blocks on gate, so tests drive the async lifecycle deterministically.
type gateRunner struct {
	err     error
	gate    chan struct{}
	entered chan struct{}
	stopped []string
	mu      sync.Mutex
}

func newGateRunner(err error) *gateRunner {
	return &gateRunner{err: err, gate: make(chan struct{}), entered: make(chan struct{}, 16)}
}

func (g *gateRunner) RunTask(task *Task, td *TaskDefinition) error {
	return g.RunTaskContext(context.Background(), task, td)
}

func (g *gateRunner) RunTaskContext(ctx context.Context, _ *Task, _ *TaskDefinition) error {
	g.entered <- struct{}{}

	select {
	case <-g.gate:
		return g.err
	case <-ctx.Done():
		return fmt.Errorf("launch cancelled: %w", ctx.Err())
	}
}

func (g *gateRunner) StopTask(task *Task) error {
	g.mu.Lock()
	defer g.mu.Unlock()

	g.stopped = append(g.stopped, task.TaskArn)

	return nil
}

func (g *gateRunner) open() { close(g.gate) }

func (g *gateRunner) awaitEntered(t *testing.T) {
	t.Helper()

	<-g.entered
}

// runTaskPromptly runs RunTask; it returns only if RunTask does not block on the launch (a hang fails by test timeout).
func runTaskPromptly(t *testing.T, b *InMemoryBackend, in RunTaskInput) []Task {
	t.Helper()

	tasks, _, err := b.RunTask(in)
	require.NoError(t, err)
	require.Len(t, tasks, 1)

	return tasks
}

func describeTask(t *testing.T, b *InMemoryBackend, arn string) Task {
	t.Helper()

	got, _, err := b.DescribeTasks("ev", []string{arn})
	require.NoError(t, err)
	require.Len(t, got, 1)

	return got[0]
}

func TestAsyncLaunch_Lifecycle(t *testing.T) {
	t.Parallel()

	tests := []struct {
		runErr     error
		name       string
		wantStatus string
		wantStop   string
		wantReason string
	}{
		{name: "gates_pass", wantStatus: statusRunning},
		{
			name:       "gate_failure",
			runErr:     &taskLaunchError{Reason: "Task failed to start: dependency not satisfied"},
			wantStatus: statusStopped,
			wantStop:   stopCodeTaskFailedToStart,
			wantReason: "Task failed to start: dependency not satisfied",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			g := newGateRunner(tt.runErr)
			b, _, tdArn := newEventBackend(t, g)
			t.Cleanup(b.Close)
			t.Cleanup(func() {
				select {
				case <-g.gate:
				default:
					g.open()
				}
			})

			tasks := runTaskPromptly(t, b, RunTaskInput{Cluster: "ev", TaskDefinition: tdArn})
			arn := tasks[0].TaskArn

			assert.Equal(t, statusProvisioning, tasks[0].LastStatus)
			assert.Nil(t, tasks[0].StartedAt)

			g.awaitEntered(t)

			mid := describeTask(t, b, arn)
			assert.Equal(t, statusActivating, mid.LastStatus)
			assert.NotNil(t, mid.CreatedAt)
			assert.NotNil(t, mid.PullStartedAt)
			assert.Nil(t, mid.PullStoppedAt)
			assert.Nil(t, mid.StartedAt)

			g.open()
			b.awaitLaunches()

			end := describeTask(t, b, arn)
			assert.Equal(t, tt.wantStatus, end.LastStatus)
			assert.Equal(t, tt.wantStop, end.StopCode)
			assert.Equal(t, tt.wantReason, end.StoppedReason)
			assert.NotNil(t, end.PullStoppedAt)

			if tt.wantStatus == statusRunning {
				assert.NotNil(t, end.StartedAt)
				assert.NotNil(t, end.ConnectivityAt)
				assert.Equal(t, connectivityConnected, end.Connectivity)

				return
			}

			assert.Nil(t, end.StartedAt)
			assert.NotNil(t, end.StoppedAt)
		})
	}
}

func TestAsyncLaunch_Cancellation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		cancel func(t *testing.T, b *InMemoryBackend, arn string)
		name   string
	}{
		{
			name: "stop_task",
			cancel: func(t *testing.T, b *InMemoryBackend, arn string) {
				t.Helper()

				stopped, err := b.StopTask("ev", arn, "changed my mind")
				require.NoError(t, err)
				assert.Equal(t, stopCodeUserInitiated, stopped.StopCode)
			},
		},
		{name: "close", cancel: func(t *testing.T, b *InMemoryBackend, _ string) { t.Helper(); b.Close() }},
		{name: "reset", cancel: func(t *testing.T, b *InMemoryBackend, _ string) { t.Helper(); b.Reset() }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			g := newGateRunner(nil)
			b, _, tdArn := newEventBackend(t, g)
			t.Cleanup(g.open)

			arn := runTaskPromptly(t, b, RunTaskInput{Cluster: "ev", TaskDefinition: tdArn})[0].TaskArn
			g.awaitEntered(t)

			tt.cancel(t, b, arn)
			b.awaitLaunches()

			b.mu.RLock("test")
			defer b.mu.RUnlock()

			assert.Zero(t, b.launches.n)

			if task, ok := b.tasks.Get(arn); ok {
				assert.Equal(t, statusStopped, task.LastStatus)
				assert.Nil(t, task.StartedAt)
			}
		})
	}
}

func TestAsyncLaunch_ServiceDoesNotDoubleLaunch(t *testing.T) {
	t.Parallel()

	g := newGateRunner(nil)
	b, _, tdArn := newEventBackend(t, g)
	t.Cleanup(g.open)
	t.Cleanup(b.Close)

	_, err := b.CreateService(CreateServiceInput{
		ServiceName: "svc", Cluster: "ev", TaskDefinition: tdArn, DesiredCount: 1,
	})
	require.NoError(t, err)

	rec := NewReconciler(b)

	for range 3 {
		rec.RunOnce(context.Background())
	}

	arns, err := b.ListTasks("ev")
	require.NoError(t, err)
	assert.Len(t, arns, 1, "a PROVISIONING task already satisfies the desired count")
}

func TestAsyncLaunch_FailureReleasesHostPorts(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		pm   PortMapping
	}{
		{name: "static", pm: PortMapping{ContainerPort: 8080, HostPort: 18080}},
		{name: "dynamic", pm: PortMapping{ContainerPort: 8080}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			g := newGateRunner(&taskLaunchError{Reason: "Task failed to start"})
			g.open()

			b := NewInMemoryBackend("123456789012", "us-west-2", g)
			t.Cleanup(b.Close)

			ci, err := b.RegisterContainerInstance("default", "i-fail0001")
			require.NoError(t, err)

			td, err := b.RegisterTaskDefinition(RegisterTaskDefinitionInput{
				Family:      "bridge-fail-" + tt.name,
				NetworkMode: networkModeBridge,
				ContainerDefinitions: []ContainerDefinition{
					{Name: "app", Image: "nginx", PortMappings: []PortMapping{tt.pm}},
				},
			})
			require.NoError(t, err)

			tasks, failures, err := b.RunTask(RunTaskInput{TaskDefinition: td.TaskDefinitionArn, LaunchType: "EC2"})
			require.NoError(t, err)
			require.Empty(t, failures)
			require.Len(t, tasks, 1)

			b.awaitLaunches()

			stored, found := b.containerInstances.Get(scopedKey("default", ci.ContainerInstanceArn))
			require.True(t, found)

			got, _, err := b.DescribeTasks("default", []string{tasks[0].TaskArn})
			require.NoError(t, err)
			require.Len(t, got, 1)
			require.Equal(t, statusStopped, got[0].LastStatus)

			b.mu.RLock("test")
			defer b.mu.RUnlock()

			assert.Empty(t, stored.AllocatedPorts, "a failed launch must release its host ports")
		})
	}
}

func TestStartTask_PinsResolvedRevision(t *testing.T) {
	t.Parallel()

	b := newTestBackend()
	t.Cleanup(b.Close)

	for range 2 {
		_, err := b.RegisterTaskDefinition(RegisterTaskDefinitionInput{
			Family:               "pin",
			ContainerDefinitions: []ContainerDefinition{{Name: "app", Image: "nginx"}},
		})
		require.NoError(t, err)
	}

	instances := make([]string, 0, 2)

	for _, id := range []string{"i-pin00001", "i-pin00002"} {
		ci, err := b.RegisterContainerInstance("default", id)
		require.NoError(t, err)

		instances = append(instances, ci.ContainerInstanceArn)
	}

	tasks, failures, err := b.StartTask(StartTaskInput{TaskDefinition: "pin", ContainerInstances: instances})
	require.NoError(t, err)
	require.Empty(t, failures)
	require.Len(t, tasks, 2)

	for _, task := range tasks {
		assert.Contains(t, task.TaskDefinitionArn, ":2")
	}
}

type tdCapturingRunner struct {
	td *TaskDefinition
	mu sync.Mutex
}

func (r *tdCapturingRunner) RunTask(task *Task, td *TaskDefinition) error {
	return r.RunTaskContext(context.Background(), task, td)
}

func (r *tdCapturingRunner) RunTaskContext(_ context.Context, _ *Task, td *TaskDefinition) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.td = td

	return nil
}

func (r *tdCapturingRunner) StopTask(*Task) error { return nil }

func TestRunTask_ContainerOverridesReachLaunch(t *testing.T) {
	t.Parallel()

	r := &tdCapturingRunner{}
	b := NewInMemoryBackend("123456789012", "us-west-2", r)
	t.Cleanup(b.Close)

	_, err := b.RegisterContainerInstance("default", "i-ovr00001")
	require.NoError(t, err)

	td, err := b.RegisterTaskDefinition(RegisterTaskDefinitionInput{
		Family: "ovr", Memory: "512",
		ContainerDefinitions: []ContainerDefinition{{
			Name: "app", Image: "nginx", Memory: 256, Command: []string{"old"},
			Environment: []KeyValuePair{{Name: "A", Value: "1"}, {Name: "B", Value: "2"}},
		}},
	})
	require.NoError(t, err)

	mem, cpu := 64, 32

	tasks, failures, err := b.RunTask(RunTaskInput{
		TaskDefinition: td.TaskDefinitionArn, LaunchType: "EC2",
		Overrides: &TaskOverride{Memory: "128", ContainerOverrides: []ContainerOverride{{
			Name: "app", Memory: &mem, CPU: &cpu, Command: []string{"new"},
			Environment: []KeyValuePair{{Name: "B", Value: "3"}, {Name: "C", Value: "4"}},
		}}},
	})
	require.NoError(t, err)
	require.Empty(t, failures)
	require.Len(t, tasks, 1)
	assert.Equal(t, "64", tasks[0].Containers[0].Memory)

	b.awaitLaunches()

	r.mu.Lock()
	defer r.mu.Unlock()

	got := r.td.ContainerDefinitions[0]
	assert.Equal(t, 64, got.Memory)
	assert.Equal(t, 32, got.CPU)
	assert.Equal(t, []string{"new"}, got.Command)
	assert.Equal(t,
		[]KeyValuePair{{Name: "A", Value: "1"}, {Name: "B", Value: "3"}, {Name: "C", Value: "4"}},
		got.Environment)

	stored, err := b.DescribeTaskDefinition(td.TaskDefinitionArn)
	require.NoError(t, err)
	assert.Equal(t, 256, stored.ContainerDefinitions[0].Memory)
	assert.Equal(t, []string{"old"}, stored.ContainerDefinitions[0].Command)
}

func TestAsyncLaunch_StopAfterFailureKeepsReassignedPort(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		restart bool
	}{
		{name: "same process"},
		{name: "after restart", restart: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			g := newGateRunner(&taskLaunchError{Reason: "Task failed to start"})
			g.open()

			b := NewInMemoryBackend("123456789012", "us-west-2", g)
			t.Cleanup(b.Close)

			ci, err := b.RegisterContainerInstance("default", "i-reassign1")
			require.NoError(t, err)

			td, err := b.RegisterTaskDefinition(RegisterTaskDefinitionInput{
				Family: "reassign", NetworkMode: networkModeBridge,
				ContainerDefinitions: []ContainerDefinition{
					{Name: "app", Image: "nginx", PortMappings: []PortMapping{{ContainerPort: 8080, HostPort: 18080}}},
				},
			})
			require.NoError(t, err)

			failed, _, err := b.RunTask(RunTaskInput{TaskDefinition: td.TaskDefinitionArn, LaunchType: "EC2"})
			require.NoError(t, err)
			require.Len(t, failed, 1)
			b.awaitLaunches()

			b.runner = &tdCapturingRunner{}

			second, failures, err := b.RunTask(RunTaskInput{TaskDefinition: td.TaskDefinitionArn, LaunchType: "EC2"})
			require.NoError(t, err)
			require.Empty(t, failures)
			require.Len(t, second, 1)

			if tt.restart {
				data := b.Snapshot(t.Context())
				b = NewInMemoryBackend("123456789012", "us-west-2", &tdCapturingRunner{})
				t.Cleanup(b.Close)
				require.NoError(t, b.Restore(t.Context(), data))
			}

			_, err = b.StopTask("default", failed[0].TaskArn, "late stop")
			require.NoError(t, err)

			third, failures, err := b.RunTask(RunTaskInput{TaskDefinition: td.TaskDefinitionArn, LaunchType: "EC2"})
			require.NoError(t, err)
			assert.Empty(t, third, "the port still belongs to the second task")
			assert.NotEmpty(t, failures)

			b.mu.RLock("test")
			defer b.mu.RUnlock()

			stored, found := b.containerInstances.Get(scopedKey("default", ci.ContainerInstanceArn))
			require.True(t, found)
			assert.True(t, stored.AllocatedPorts[hostPortKey(transportTCP, 18080)])
		})
	}
}

func TestTaskReservation_AppliesContainerOverrides(t *testing.T) {
	t.Parallel()

	mem := 768
	td := &TaskDefinition{ContainerDefinitions: []ContainerDefinition{{Name: "app", Image: "nginx", Memory: 256}}}

	tests := []struct {
		overrides *TaskOverride
		name      string
		wantMem   float64
	}{
		{name: "no overrides", wantMem: 256},
		{
			name:      "container memory override",
			overrides: &TaskOverride{ContainerOverrides: []ContainerOverride{{Name: "app", Memory: &mem}}},
			wantMem:   768,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, got := taskReservation(&Task{Overrides: tt.overrides}, td)
			assert.InDelta(t, tt.wantMem, got, 0)
			assert.Equal(t, 256, td.ContainerDefinitions[0].Memory, "the registered definition is untouched")
		})
	}
}

var errBoom = errors.New("task definition gone")

func TestStartOnInstances_KeepsEarlierResultsOnLaterError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		failOn       string
		wantTasks    int
		wantFailures int
		wantErr      bool
	}{
		{name: "later error keeps earlier task", failOn: "ci-2", wantTasks: 1, wantFailures: 1},
		{name: "first error is returned", failOn: "ci-1", wantErr: true},
		{name: "no error", wantTasks: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tasks, failures, err := startOnInstances([]string{"ci-1", "ci-2"},
				func(ci string) ([]Task, []Failure, error) {
					if ci == tt.failOn {
						return nil, nil, errBoom
					}

					return []Task{{TaskArn: "task-" + ci}}, nil, nil
				})

			if tt.wantErr {
				require.ErrorIs(t, err, errBoom)

				return
			}

			require.NoError(t, err)
			assert.Len(t, tasks, tt.wantTasks)
			assert.Len(t, failures, tt.wantFailures)
		})
	}
}

func TestReleaseTaskHostPorts_OnlyForPortReservingModes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		networkMode string
		wantHeld    bool
	}{
		{name: "bridge releases", networkMode: networkModeBridge},
		{name: "awsvpc keeps another task's reservation", networkMode: "awsvpc", wantHeld: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := NewInMemoryBackend("123456789012", "us-west-2", &tdCapturingRunner{})
			t.Cleanup(b.Close)

			ci, err := b.RegisterContainerInstance("default", "i-release")
			require.NoError(t, err)

			td, err := b.RegisterTaskDefinition(RegisterTaskDefinitionInput{
				Family: "release-" + tt.networkMode, NetworkMode: tt.networkMode,
				ContainerDefinitions: []ContainerDefinition{
					{Name: "app", Image: "nginx", PortMappings: []PortMapping{{ContainerPort: 8080, HostPort: 8080}}},
				},
			})
			require.NoError(t, err)

			b.mu.Lock("test")
			defer b.mu.Unlock()

			stored, found := b.containerInstances.Get(scopedKey("default", ci.ContainerInstanceArn))
			require.True(t, found)

			key := hostPortKey(transportTCP, 8080)
			stored.AllocatedPorts = map[string]bool{key: true}

			b.releaseTaskHostPortsLocked("default", &Task{
				TaskDefinitionArn: td.TaskDefinitionArn, ContainerInstanceArn: ci.ContainerInstanceArn,
				Containers: []Container{{NetworkBindings: []NetworkBinding{
					{HostPort: 8080, ContainerPort: 8080, Protocol: transportTCP},
				}}},
			})

			assert.Equal(t, tt.wantHeld, stored.AllocatedPorts[key])
		})
	}
}
