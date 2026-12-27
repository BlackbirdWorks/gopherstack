package rgtapi

import (
	"context"

	timestreamquerybackend "github.com/blackbirdworks/gopherstack/services/timestreamquery"

	"github.com/blackbirdworks/gopherstack/internal/wiring/common"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	rgtapibackend "github.com/blackbirdworks/gopherstack/services/resourcegroupstaggingapi"
)

// wireInventoryTimestreamQuery lists every scheduled query of the request Region for Resource Explorer; the
// tagging aggregation carries only the tagged ones, through the Timestream Write tag store.
func wireInventoryTimestreamQuery(bk rgtapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*timestreamquerybackend.Handler)
	if !ok {
		return
	}

	tsqBk, ok := h.Backend.(*timestreamquerybackend.InMemoryBackend)
	if !ok {
		return
	}

	registerInventory(bk, func(ctx context.Context) []common.TaggedARNEntry {
		queries := tsqBk.ListScheduledQueriesFull(ctx)
		out := make([]common.TaggedARNEntry, 0, len(queries))

		for _, q := range queries {
			out = append(out, common.TaggedARNEntry{ARN: q.Arn, Tags: q.Tags})
		}

		return out
	}, func(arn string) string { return nestedResourceType(arn, "timestream") })
}
