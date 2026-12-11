package dax

import (
	"context"
	"sync/atomic"

	awsddb "github.com/aws/aws-sdk-go-v2/service/dynamodb"

	"github.com/blackbirdworks/gopherstack/services/dax/dataplane"
	dynamodb "github.com/blackbirdworks/gopherstack/services/dynamodb"
)

// regionBackend routes data-plane calls to the shared DynamoDB backend, scoped
// to the cluster region, or to a private fallback store when none is wired.
type regionBackend struct {
	fallback dataplane.Backend
	shared   atomic.Pointer[dynamodb.InMemoryDB]
	region   string
}

var _ dataplane.Backend = (*regionBackend)(nil)

func (r *regionBackend) target(ctx context.Context) (dataplane.Backend, context.Context) {
	if db := r.shared.Load(); db != nil {
		if r.region != "" {
			ctx = dynamodb.WithRegion(ctx, r.region)
		}

		return db, ctx
	}

	return r.fallback, ctx
}

func (r *regionBackend) GetItem(ctx context.Context, in *awsddb.GetItemInput) (*awsddb.GetItemOutput, error) {
	b, ctx := r.target(ctx)

	return b.GetItem(ctx, in)
}

func (r *regionBackend) PutItem(ctx context.Context, in *awsddb.PutItemInput) (*awsddb.PutItemOutput, error) {
	b, ctx := r.target(ctx)

	return b.PutItem(ctx, in)
}

func (r *regionBackend) DeleteItem(ctx context.Context, in *awsddb.DeleteItemInput) (*awsddb.DeleteItemOutput, error) {
	b, ctx := r.target(ctx)

	return b.DeleteItem(ctx, in)
}

func (r *regionBackend) UpdateItem(ctx context.Context, in *awsddb.UpdateItemInput) (*awsddb.UpdateItemOutput, error) {
	b, ctx := r.target(ctx)

	return b.UpdateItem(ctx, in)
}

func (r *regionBackend) Query(ctx context.Context, in *awsddb.QueryInput) (*awsddb.QueryOutput, error) {
	b, ctx := r.target(ctx)

	return b.Query(ctx, in)
}

func (r *regionBackend) Scan(ctx context.Context, in *awsddb.ScanInput) (*awsddb.ScanOutput, error) {
	b, ctx := r.target(ctx)

	return b.Scan(ctx, in)
}

func (r *regionBackend) BatchGetItem(
	ctx context.Context, in *awsddb.BatchGetItemInput,
) (*awsddb.BatchGetItemOutput, error) {
	b, ctx := r.target(ctx)

	return b.BatchGetItem(ctx, in)
}

func (r *regionBackend) BatchWriteItem(
	ctx context.Context, in *awsddb.BatchWriteItemInput,
) (*awsddb.BatchWriteItemOutput, error) {
	b, ctx := r.target(ctx)

	return b.BatchWriteItem(ctx, in)
}

func (r *regionBackend) TransactGetItems(
	ctx context.Context, in *awsddb.TransactGetItemsInput,
) (*awsddb.TransactGetItemsOutput, error) {
	b, ctx := r.target(ctx)

	return b.TransactGetItems(ctx, in)
}

func (r *regionBackend) TransactWriteItems(
	ctx context.Context, in *awsddb.TransactWriteItemsInput,
) (*awsddb.TransactWriteItemsOutput, error) {
	b, ctx := r.target(ctx)

	return b.TransactWriteItems(ctx, in)
}

func (r *regionBackend) DescribeTable(
	ctx context.Context, in *awsddb.DescribeTableInput,
) (*awsddb.DescribeTableOutput, error) {
	b, ctx := r.target(ctx)

	return b.DescribeTable(ctx, in)
}
