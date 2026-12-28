package stepfunctions

import (
	"context"

	"github.com/blackbirdworks/gopherstack/internal/wiring/common"
	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	"github.com/blackbirdworks/gopherstack/pkgs/regionpeers"
	ecsbackend "github.com/blackbirdworks/gopherstack/services/ecs"
	gluebackend "github.com/blackbirdworks/gopherstack/services/glue"
)

// regionalECSBackend maps a region to its ECS backend, falling back to home.
func regionalECSBackend(
	h *ecsbackend.Handler, home *ecsbackend.InMemoryBackend,
) func(string) *ecsbackend.InMemoryBackend {
	return func(region string) *ecsbackend.InMemoryBackend {
		if bk, ok := regionpeers.Backend[*ecsbackend.InMemoryBackend](h.BackendFor, region); ok {
			return bk
		}

		return home
	}
}

// regionalGlueBackend maps a region to its Glue backend, falling back to home.
func regionalGlueBackend(
	h *gluebackend.Handler, home *gluebackend.InMemoryBackend,
) func(string) *gluebackend.InMemoryBackend {
	return func(region string) *gluebackend.InMemoryBackend {
		if bk, ok := regionpeers.Backend[*gluebackend.InMemoryBackend](h.BackendFor, region); ok {
			return bk
		}

		return home
	}
}

// sfnECSAdapter runs Step Functions ECS tasks in the region of the cluster, task definition or execution.
type sfnECSAdapter struct {
	handler *ecsbackend.Handler
	home    *ecsbackend.InMemoryBackend
}

func (a *sfnECSAdapter) SFNRunTask(ctx context.Context, input map[string]any) (any, error) {
	cluster, _ := input["Cluster"].(string)
	taskDef, _ := input["TaskDefinition"].(string)

	return regionalECSBackend(a.handler, a.home)(common.OriginRegion(ctx, cluster, taskDef)).SFNRunTask(ctx, input)
}

// sfnGlueAdapter starts Step Functions Glue job runs in the execution's region.
type sfnGlueAdapter struct {
	handler *gluebackend.Handler
	home    *gluebackend.InMemoryBackend
}

func (a *sfnGlueAdapter) SFNStartJobRun(
	ctx context.Context, jobName string, args map[string]string,
) (string, error) {
	return regionalGlueBackend(a.handler, a.home)(awsmeta.Region(ctx)).SFNStartJobRun(ctx, jobName, args)
}

// NewECSIntegration adapts ECS for Step Functions RunTask, routing to the task's region.
func NewECSIntegration(handler *ecsbackend.Handler, home *ecsbackend.InMemoryBackend) *sfnECSAdapter {
	return &sfnECSAdapter{handler: handler, home: home}
}

// NewGlueIntegration adapts Glue for Step Functions StartJobRun, routing to the execution's region.
func NewGlueIntegration(handler *gluebackend.Handler, home *gluebackend.InMemoryBackend) *sfnGlueAdapter {
	return &sfnGlueAdapter{handler: handler, home: home}
}
