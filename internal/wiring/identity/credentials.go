package identity

import (
	"github.com/blackbirdworks/gopherstack/pkgs/credcheck"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	iambackend "github.com/blackbirdworks/gopherstack/services/iam"
	lambdabackend "github.com/blackbirdworks/gopherstack/services/lambda"
	stsbackend "github.com/blackbirdworks/gopherstack/services/sts"
)

// NewCredentialResolver maps an active IAM access key or STS session to its secret access key.
func NewCredentialResolver(iamH *iambackend.Handler, stsH *stsbackend.Handler) credcheck.Resolver {
	return func(accessKeyID, sessionToken string) (string, bool) {
		if secret, ok := iamAccessKeySecret(iamH, accessKeyID); ok {
			return secret, true
		}

		if stsH != nil {
			if sess := stsH.Backend.LookupSession(accessKeyID, sessionToken); sess != nil {
				return sess.SecretAccessKey, true
			}
		}

		return "", false
	}
}

func iamAccessKeySecret(iamH *iambackend.Handler, accessKeyID string) (string, bool) {
	if iamH == nil {
		return "", false
	}

	lister, ok := iamH.Backend.(interface{ ListAllAccessKeys() []iambackend.AccessKey })
	if !ok {
		return "", false
	}

	for _, k := range lister.ListAllAccessKeys() {
		if k.AccessKeyID == accessKeyID && k.Status != "Inactive" {
			return k.SecretAccessKey, true
		}
	}

	return "", false
}

// WireLambdaFunctionURLCredentials lets AWS_IAM Function URLs verify requests signed with IAM user keys
// and STS session credentials.
func WireLambdaFunctionURLCredentials(byName map[string]service.Registerable) {
	lambdaH, ok := byName["Lambda"].(*lambdabackend.Handler)
	if !ok {
		return
	}

	bk, ok := lambdaH.Backend.(*lambdabackend.InMemoryBackend)
	if !ok {
		return
	}

	iamH, _ := byName["IAM"].(*iambackend.Handler)
	stsH, _ := byName["STS"].(*stsbackend.Handler)

	bk.SetCredentialResolver(NewCredentialResolver(iamH, stsH))
}
