package app

import (
	"context"

	"github.com/labstack/echo/v5"

	"github.com/blackbirdworks/gopherstack/pkgs/credcheck"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	apigwbackend "github.com/blackbirdworks/gopherstack/services/apigateway"
	iambackend "github.com/blackbirdworks/gopherstack/services/iam"
	kmsbackend "github.com/blackbirdworks/gopherstack/services/kms"
	s3backend "github.com/blackbirdworks/gopherstack/services/s3"
	stsbackend "github.com/blackbirdworks/gopherstack/services/sts"
)

type s3KMSKeys struct{ kms kmsbackend.StorageBackend }

func (k s3KMSKeys) KMSKeyExists(ctx context.Context, keyID string) bool {
	_, err := k.kms.DescribeKey(ctx, &kmsbackend.DescribeKeyInput{KeyID: keyID})

	return err == nil
}

// wireS3Options applies the S3 and API Gateway option toggles that need cross-service
// or CLI context: SSE-KMS key validation, S3-scoped signature verification, CORS overrides.
func wireS3Options(appCtx *service.AppContext, byName map[string]service.Registerable) {
	cli, _ := appCtx.Config.(*CLI)

	if s3h, ok := byName["S3"].(*s3backend.S3Handler); ok {
		if kmsH, isKMS := byName["KMS"].(*kmsbackend.Handler); isKMS {
			s3h.SetKMSKeyChecker(s3KMSKeys{kms: kmsH.Backend})
		}

		wireS3MFA(s3h, byName)
		wireS3Credentials(s3h, cli, byName)

		if cli != nil && cli.S3.ValidateSignatures {
			s3h.WithPresignValidation(cli.SigV4Secret)
		}
	}

	if apigw, ok := byName["APIGateway"].(*apigwbackend.Handler); ok && cli != nil {
		apigw.DisableCustomCORS = cli.CORS.DisableAPIGWCORS
	}
}

// wireS3MFA lets S3 validate x-amz-mfa tokens against IAM virtual MFA devices.
func wireS3MFA(s3h *s3backend.S3Handler, byName map[string]service.Registerable) {
	iamH, ok := byName["IAM"].(*iambackend.Handler)
	if !ok {
		return
	}

	if v, canValidate := iamH.Backend.(s3backend.MFATokenValidator); canValidate {
		s3h.SetMFAValidator(v)
	}
}

// wireS3Credentials builds the accepted-key store, lets IAM access keys and STS
// sessions count as accepted credentials, and registers the control route.
func wireS3Credentials(s3h *s3backend.S3Handler, cli *CLI, byName map[string]service.Registerable) {
	if cli == nil || !cli.S3.CredentialCheck {
		return
	}

	store := credcheck.New(true, credcheck.ParseKeys(cli.S3.AccessKeys))
	iamH, _ := byName["IAM"].(*iambackend.Handler)
	stsH, _ := byName["STS"].(*stsbackend.Handler)

	store.SetResolver(newCredentialResolver(iamH, stsH))

	s3h.SetCredentialStore(store)
}

// registerCredentialEndpoints mounts the /_gopherstack/credentials control route
// when S3 credential checking is on.
func registerCredentialEndpoints(e *echo.Echo, services []service.Registerable) {
	for _, svc := range services {
		if s3h, ok := svc.(*s3backend.S3Handler); ok && s3h.CredentialStore().Enabled() {
			credcheck.RegisterRoutes(e, s3h.CredentialStore())
		}
	}
}

func newCredentialResolver(iamH *iambackend.Handler, stsH *stsbackend.Handler) credcheck.Resolver {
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
