package rgtapi

import (
	"context"

	"github.com/blackbirdworks/gopherstack/internal/wiring/common"
	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	resourcegroupstaggingapibackend "github.com/blackbirdworks/gopherstack/services/resourcegroupstaggingapi"
)

// taggedEntries converts a service's TaggedEntry slice to the bridge's entry type.
func taggedEntries[T ~struct {
	Tags map[string]string
	ARN  string
}](items []T) []common.TaggedARNEntry {
	out := make([]common.TaggedARNEntry, len(items))
	for i, it := range items {
		out[i] = common.TaggedARNEntry(it)
	}

	return out
}

// asBackend returns v as B, or home when v is not a B.
func asBackend[B any](v any, home B) B {
	if b, ok := v.(B); ok {
		return b
	}

	return home
}

// regionalTagSpec describes one region-isolated service's tagging surface.
type regionalTagSpec[B any] struct {
	backendFor     func(region string) B
	backendForCtx  func(ctx context.Context, region string) B
	list           func(B) []common.TaggedARNEntry
	inventory      func(B) []common.TaggedARNEntry
	tag            func(B, context.Context, string, map[string]string) error
	untag          func(B, context.Context, string, []string) error
	resourceTypeOf func(arn string) string
	arnService     string
}

// resolve picks the backend for region, scoped to the caller's account when the service is per-account.
func (s regionalTagSpec[B]) resolve(ctx context.Context, region string) B {
	if s.backendForCtx != nil {
		return s.backendForCtx(ctx, region)
	}

	return s.backendFor(region)
}

// entryResources converts bridge entries to tagging resources typed by resourceTypeOf.
func entryResources(
	items []common.TaggedARNEntry, resourceTypeOf func(string) string,
) []resourcegroupstaggingapibackend.TaggedResource {
	out := make([]resourcegroupstaggingapibackend.TaggedResource, 0, len(items))

	for _, item := range items {
		out = append(out, resourcegroupstaggingapibackend.TaggedResource{
			ResourceARN: item.ARN, ResourceType: resourceTypeOf(item.ARN), Tags: item.Tags,
		})
	}

	return out
}

// provider lists the request region's entries through list as tagging resources.
func (s regionalTagSpec[B]) provider(
	list func(B) []common.TaggedARNEntry,
) resourcegroupstaggingapibackend.ResourceProvider {
	return func(ctx context.Context) []resourcegroupstaggingapibackend.TaggedResource {
		return entryResources(list(s.resolve(ctx, awsmeta.Region(ctx))), s.resourceTypeOf)
	}
}

// wireRegionalTagging lists the request region's resources and tags or untags in the ARN's region.
func wireRegionalTagging[B any](bk resourcegroupstaggingapibackend.StorageBackend, spec regionalTagSpec[B]) {
	if spec.inventory != nil {
		registerInventoryProvider(bk, spec.provider(spec.inventory))
	}

	registerTaggingService(
		bk,
		spec.provider(spec.list),
		spec.arnService,
		func(ctx context.Context, arn string, newTags map[string]string) error {
			return spec.tag(spec.resolve(ctx, originRegion(ctx, arn)), ctx, arn, newTags)
		},
		func(ctx context.Context, arn string, keys []string) error {
			return spec.untag(spec.resolve(ctx, originRegion(ctx, arn)), ctx, arn, keys)
		},
	)
}

// taggedEntry is the TaggedEntry shape every bridged service shares.
type taggedEntry interface {
	~struct {
		Tags map[string]string
		ARN  string
	}
}

// tagSurface is the plain tagging surface of a bridged backend.
type tagSurface[E taggedEntry] interface {
	TaggedResources() []E
	InventoryResources() []E
	TagResource(arn string, tags map[string]string) error
	UntagResource(arn string, keys []string) error
}

// wireStdRegionalTagging bridges a backend with the plain tagging surface, one backend per region.
func wireStdRegionalTagging[B tagSurface[E], E taggedEntry](
	bk resourcegroupstaggingapibackend.StorageBackend,
	arnService string,
	resourceTypeOf func(string) string,
	backendOf func(region string) any,
) {
	home, ok := backendOf("").(B)
	if !ok {
		return
	}

	wireRegionalTagging(bk, regionalTagSpec[B]{
		arnService:     arnService,
		resourceTypeOf: resourceTypeOf,
		backendFor:     func(region string) B { return asBackend(backendOf(region), home) },
		list:           func(b B) []common.TaggedARNEntry { return taggedEntries(b.TaggedResources()) },
		inventory:      func(b B) []common.TaggedARNEntry { return taggedEntries(b.InventoryResources()) },
		tag: func(b B, _ context.Context, arn string, tags map[string]string) error {
			return b.TagResource(arn, tags)
		},
		untag: func(b B, _ context.Context, arn string, keys []string) error {
			return b.UntagResource(arn, keys)
		},
	})
}

// arnResourceType returns a resourceTypeOf that derives the type from the ARN for service.
func arnResourceType(service string) func(string) string {
	return func(arn string) string { return common.ResourceTypeFromARN(arn, service) }
}

// regionalBackendFor resolves a region's backend as B through backendOf, falling back to the home one.
func regionalBackendFor[B any](backendOf func(region string) any) func(string) B {
	home, _ := backendOf("").(B)

	return func(region string) B { return asBackend(backendOf(region), home) }
}
