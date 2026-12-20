package app

import (
	"context"

	"github.com/blackbirdworks/gopherstack/pkgs/service"
	iambackend "github.com/blackbirdworks/gopherstack/services/iam"
	rumbackend "github.com/blackbirdworks/gopherstack/services/rum"
	s3vectorsbackend "github.com/blackbirdworks/gopherstack/services/s3vectors"
)

// policyByARN adapts a backend's ARN-keyed resource policy lookup to IAM enforcement.
type policyByARN func(resourceARN string) string

func (f policyByARN) GetResourcePolicy(_ context.Context, resourceARN string) (string, error) {
	return f(resourceARN), nil
}

// extractAPIResourcePolicyProvider exposes the resource policies of app monitors and vector buckets.
func extractAPIResourcePolicyProvider(svc service.Registerable) iambackend.ResourcePolicyProvider {
	switch h := svc.(type) {
	case *rumbackend.Handler:
		return policyByARN(h.Backend.ResourcePolicy)
	case *s3vectorsbackend.Handler:
		return policyByARN(h.Backend.ResourcePolicy)
	}

	return nil
}
