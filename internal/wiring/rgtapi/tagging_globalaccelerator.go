package rgtapi

import (
	"context"

	globalacceleratorbackend "github.com/blackbirdworks/gopherstack/services/globalaccelerator"

	"github.com/blackbirdworks/gopherstack/internal/wiring/common"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	rgtapibackend "github.com/blackbirdworks/gopherstack/services/resourcegroupstaggingapi"
)

func wireTaggingGlobalAccelerator(bk rgtapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*globalacceleratorbackend.Handler)
	if !ok {
		return
	}

	wireTaggingARNResources(
		bk, "globalaccelerator",
		func(arn string) string { return common.ResourceTypeFromARN(arn, "globalaccelerator") },
		func() []common.TaggedARNEntry { return taggedEntries(h.Backend.TaggedResources()) },
		func(context.Context) []common.TaggedARNEntry { return taggedEntries(h.Backend.InventoryResources()) },
		h.Backend.TagResource,
		h.Backend.UntagResource,
	)
}
