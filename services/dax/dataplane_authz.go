package dax

import (
	"context"

	"github.com/blackbirdworks/gopherstack/services/dax/dataplane"
)

// ResourceAuthorizer evaluates IAM for a caller identified by access key; internal/app supplies it under --enforce-iam.
type ResourceAuthorizer interface {
	Allows(ctx context.Context, c dataplane.Credentials, action, resource string) bool
}

// clusterAuthorizer allows an action when IAM allows it on at least one cluster ARN of the data plane's region.
// A connection is not addressed to a named cluster, so no cluster means no access.
type clusterAuthorizer struct {
	backend StorageBackend
	authz   ResourceAuthorizer
}

func (c clusterAuthorizer) Authorize(ctx context.Context, cr dataplane.Credentials, action string) bool {
	token := ""

	for {
		clusters, next, err := c.backend.DescribeClusters(nil, 0, token)
		if err != nil {
			return false
		}

		for _, cl := range clusters {
			if c.authz.Allows(ctx, cr, action, cl.ClusterArn) {
				return true
			}
		}

		if next == "" {
			return false
		}

		token = next
	}
}

// SetAuthorizer makes the data plane authorize every item operation with a. nil disables authorization.
// It is a no-op when the data plane is disabled.
func (h *Handler) SetAuthorizer(a ResourceAuthorizer) {
	if h.DataPlane == nil {
		return
	}

	if a == nil {
		h.DataPlane.server.SetAuthorizer(nil)

		return
	}

	h.DataPlane.server.SetAuthorizer(clusterAuthorizer{backend: h.Backend, authz: a})
}
