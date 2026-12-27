package app

import (
	"context"
	"strings"

	"github.com/blackbirdworks/gopherstack/internal/wiring/common"
	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	daxbackend "github.com/blackbirdworks/gopherstack/services/dax"
	"github.com/blackbirdworks/gopherstack/services/dax/dataplane"
	iambackend "github.com/blackbirdworks/gopherstack/services/iam"
)

const arnRegionField = 3

// daxIAMAuthorizer evaluates dax:<Operation> for data-plane callers with the same engine as the HTTP middleware.
type daxIAMAuthorizer struct {
	keys *iambackend.KeyAuthorizer
}

func (a daxIAMAuthorizer) Allows(ctx context.Context, c dataplane.Credentials, action, resource string) bool {
	caller := iambackend.KeyCaller{
		AccessKeyID: c.AccessKeyID, SessionToken: c.SessionToken, SourceIP: c.SourceIP,
	}
	if parts := strings.Split(resource, ":"); len(parts) > arnRegionField {
		caller.Region = parts[arnRegionField]
	}

	return a.keys.Allows(ctx, caller, action, resource)
}

// wireDAXAuthorizer makes the DAX data plane (port 8111, outside the HTTP middleware) enforce IAM.
func wireDAXAuthorizer(
	services []service.Registerable,
	backend iambackend.EnforcementBackend,
	resolvers awsmeta.PrincipalResolverChain,
	cfg iambackend.EnforcementConfig,
) {
	daxH, ok := common.ServiceByName(services)["DAX"].(*daxbackend.Handler)
	if !ok {
		return
	}

	daxH.SetAuthorizer(daxIAMAuthorizer{keys: &iambackend.KeyAuthorizer{
		Backend: backend, Resolvers: resolvers, Config: cfg,
	}})
}
