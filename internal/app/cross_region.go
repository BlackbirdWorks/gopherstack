package app

import (
	"context"
	"errors"

	"github.com/blackbirdworks/gopherstack/internal/wiring/common"
	"github.com/blackbirdworks/gopherstack/pkgs/regionpeers"
	ec2backend "github.com/blackbirdworks/gopherstack/services/ec2"
	elbv2backend "github.com/blackbirdworks/gopherstack/services/elbv2"
	mqbackend "github.com/blackbirdworks/gopherstack/services/mq"
	rdsbackend "github.com/blackbirdworks/gopherstack/services/rds"
	rdsdatabackend "github.com/blackbirdworks/gopherstack/services/rdsdata"
	timestreamwritebackend "github.com/blackbirdworks/gopherstack/services/timestreamwrite"
)

var errOpenSearchRegionUnavailable = errors.New("opensearch backend unavailable for region")

// inRegion returns ctx carrying region; an empty region leaves ctx unchanged.
func inRegion(ctx context.Context, region string) context.Context {
	return common.InRegion(ctx, region)
}

// regionalEC2Backend maps a region to its EC2 backend, falling back to home.
func regionalEC2Backend(
	h *ec2backend.Handler, home *ec2backend.InMemoryBackend,
) func(string) *ec2backend.InMemoryBackend {
	return common.RegionalBackend[*ec2backend.InMemoryBackend](h.BackendFor, home)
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
