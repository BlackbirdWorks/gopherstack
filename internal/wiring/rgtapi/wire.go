// Package rgtapi wires the Resource Groups Tagging API to the service backends it aggregates.
package rgtapi

import (
	"context"

	"github.com/blackbirdworks/gopherstack/internal/wiring/common"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
)

// Wire connects the tagging backend to every service's tag provider, tagger and untagger.
func Wire(taggingReg service.Registerable, byName map[string]service.Registerable) {
	wireResourceGroupsTagging(taggingReg, byName)
}

func originRegion(ctx context.Context, arns ...string) string {
	return common.OriginRegion(ctx, arns...)
}

func inRegion(ctx context.Context, region string) context.Context {
	return common.InRegion(ctx, region)
}
