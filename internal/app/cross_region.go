package app

import (
	"context"
	"errors"
	"time"

	"github.com/blackbirdworks/gopherstack/internal/wiring/common"
	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	"github.com/blackbirdworks/gopherstack/pkgs/cwmetric"
	"github.com/blackbirdworks/gopherstack/pkgs/regionpeers"
	cwbackend "github.com/blackbirdworks/gopherstack/services/cloudwatch"
	ec2backend "github.com/blackbirdworks/gopherstack/services/ec2"
	ecsbackend "github.com/blackbirdworks/gopherstack/services/ecs"
	elbv2backend "github.com/blackbirdworks/gopherstack/services/elbv2"
	gluebackend "github.com/blackbirdworks/gopherstack/services/glue"
	mqbackend "github.com/blackbirdworks/gopherstack/services/mq"
	rdsbackend "github.com/blackbirdworks/gopherstack/services/rds"
	rdsdatabackend "github.com/blackbirdworks/gopherstack/services/rdsdata"
	timestreamwritebackend "github.com/blackbirdworks/gopherstack/services/timestreamwrite"
)

var errOpenSearchRegionUnavailable = errors.New("opensearch backend unavailable for region")

// originRegion returns the region of the first ARN that names one, else the context region.
func originRegion(ctx context.Context, arns ...string) string {
	return common.OriginRegion(ctx, arns...)
}

// inRegion returns ctx carrying region; an empty region leaves ctx unchanged.
func inRegion(ctx context.Context, region string) context.Context {
	return common.InRegion(ctx, region)
}

// regionalMetricEmitter publishes a metric to the CloudWatch backend of the emitting resource's region.
func regionalMetricEmitter(cwH *cwbackend.Handler) cwmetric.EmitterFunc {
	return func(p cwmetric.Point) error {
		dims := make([]cwbackend.Dimension, len(p.Dimensions))
		for i, d := range p.Dimensions {
			dims[i] = cwbackend.Dimension{Name: d.Name, Value: d.Value}
		}

		return cwH.BackendFor(p.Region).PutMetricData(p.Namespace, []cwbackend.MetricDatum{{
			MetricName: p.Name,
			Namespace:  p.Namespace,
			Value:      p.Value,
			HasValue:   true,
			Count:      1,
			Sum:        p.Value,
			Min:        p.Value,
			Max:        p.Value,
			Unit:       p.Unit,
			Dimensions: dims,
			Timestamp:  time.Now(),
		}})
	}
}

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

	return regionalECSBackend(a.handler, a.home)(originRegion(ctx, cluster, taskDef)).SFNRunTask(ctx, input)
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

// regionalEC2Backend maps a region to its EC2 backend, falling back to home.
func regionalEC2Backend(
	h *ec2backend.Handler, home *ec2backend.InMemoryBackend,
) func(string) *ec2backend.InMemoryBackend {
	return func(region string) *ec2backend.InMemoryBackend {
		if bk, ok := regionpeers.Backend[*ec2backend.InMemoryBackend](h.BackendFor, region); ok {
			return bk
		}

		return home
	}
}

// regionalELBv2Backend maps a region to its ELBv2 backend, falling back to home.
func regionalELBv2Backend(
	h *elbv2backend.Handler, home *elbv2backend.InMemoryBackend,
) func(string) *elbv2backend.InMemoryBackend {
	return func(region string) *elbv2backend.InMemoryBackend {
		if bk, ok := regionpeers.Backend[*elbv2backend.InMemoryBackend](h.BackendFor, region); ok {
			return bk
		}

		return home
	}
}

// mqRegionResolver finds a broker's consumer endpoint in the region its ARN names.
type mqRegionResolver struct{ handler *mqbackend.Handler }

func (r *mqRegionResolver) MQConsumerEndpoint(brokerARN string) (string, string, bool) {
	bk, ok := r.handler.BackendFor(common.ARNRegion(brokerARN)).(*mqbackend.InMemoryBackend)
	if !ok {
		return "", "", false
	}

	return bk.MQConsumerEndpoint(brokerARN)
}

// rdsDataResolver finds the Aurora engine behind a cluster ARN in the region the ARN names.
type rdsDataResolver struct{ handler *rdsbackend.Handler }

func (r *rdsDataResolver) DataAPITarget(resourceARN string) (rdsdatabackend.RealTarget, error) {
	return r.handler.BackendFor(common.ARNRegion(resourceARN)).DataAPITarget(resourceARN)
}

// timestreamTagWriter mirrors scheduled-query tags into the Timestream Write backend of the ARN's region.
type timestreamTagWriter struct {
	handler *timestreamwritebackend.Handler
}

func (w *timestreamTagWriter) TagResource(arn string, tags map[string]string) error {
	return w.handler.BackendFor(common.ARNRegion(arn)).TagResource(arn, tags)
}

func (w *timestreamTagWriter) UntagResource(arn string, keys []string) error {
	return w.handler.BackendFor(common.ARNRegion(arn)).UntagResource(arn, keys)
}

// timestreamCatalog answers Timestream Query's table-existence checks from the Timestream Write backends.
type timestreamCatalog struct {
	handler *timestreamwritebackend.Handler
}

func (c *timestreamCatalog) DatabaseExists(region, database string) bool {
	_, err := c.handler.BackendFor(region).DescribeDatabase(database)

	return err == nil
}

func (c *timestreamCatalog) TableExists(region, database, table string) bool {
	_, err := c.handler.BackendFor(region).DescribeTable(database, table)

	return err == nil
}
