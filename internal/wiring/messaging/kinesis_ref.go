package messaging

import (
	"context"

	"github.com/blackbirdworks/gopherstack/internal/wiring/common"
	kinesisbackend "github.com/blackbirdworks/gopherstack/services/kinesis"
)

// KinesisRefContext resolves a stream ARN to its region-scoped context and name; a bare name stays as is.
func KinesisRefContext(ctx context.Context, ref string) (context.Context, string) {
	if common.ARNRegion(ref) == "" {
		return ctx, ref
	}

	return kinesisbackend.ContextAndNameFromStreamARN(ctx, ref)
}
