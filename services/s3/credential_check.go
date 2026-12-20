package s3

import (
	"context"
	"net/http"
	"strings"

	"github.com/blackbirdworks/gopherstack/pkgs/credcheck"
	"github.com/blackbirdworks/gopherstack/pkgs/httputils"
)

type signingSecretKey struct{}

// SetCredentialStore turns on access-key checking for S3 requests against s.
func (h *S3Handler) SetCredentialStore(s *credcheck.Store) { h.creds = s }

// CredentialStore returns the accepted-key store, nil when checking is off.
func (h *S3Handler) CredentialStore() *credcheck.Store { return h.creds }

// effectiveSecret returns the secret signatures are verified against: the one
// registered for the request's access key, else the global --sigv4-secret.
func (h *S3Handler) effectiveSecret(ctx context.Context) string {
	if s, ok := ctx.Value(signingSecretKey{}).(string); ok && s != "" {
		return s
	}

	return h.PresignSecret
}

// checkCredentials rejects requests whose access key is absent (403
// AccessDenied) or not accepted (403 InvalidAccessKeyId) when credential
// checking is on, and carries the key's secret, if any, in the returned context
// so the existing SigV4 verification checks signatures against it.
func (h *S3Handler) checkCredentials(
	ctx context.Context, w http.ResponseWriter, r *http.Request,
) (context.Context, bool) {
	if !h.creds.Enabled() {
		return ctx, true
	}

	id, token, ok := requestAccessKey(r)
	if !ok {
		WriteError(ctx, w, r, ErrAccessDenied)

		return ctx, false
	}

	secret, found := h.creds.Lookup(id, token)
	if !found {
		_, secret, found = h.Backend.ExpressSessionSecret(id, r.Header.Get(headerAmzSessionToken))
	}

	if !found {
		httputils.WriteS3ErrorResponse(ctx, w, r, ErrorResponse{
			Code:    "InvalidAccessKeyId",
			Message: "The AWS Access Key Id you provided does not exist in our records.",
		}, http.StatusForbidden)

		return ctx, false
	}

	if secret != "" {
		ctx = context.WithValue(ctx, signingSecretKey{}, secret)
	}

	return ctx, true
}

// requestAccessKey extracts the access key id and security token from the
// Authorization header or presigned query credentials.
func requestAccessKey(r *http.Request) (string, string, bool) {
	if auth := r.Header.Get("Authorization"); auth != "" {
		scope, parsed := parseAuthorizationHeader(auth)
		if !parsed || scope.accessKeyID == "" {
			return "", "", false
		}

		return scope.accessKeyID, r.Header.Get("X-Amz-Security-Token"), true
	}

	q := r.URL.Query()
	if cred := q.Get("X-Amz-Credential"); cred != "" {
		id, _, _ := strings.Cut(cred, "/")

		return id, q.Get("X-Amz-Security-Token"), id != ""
	}

	if id := q.Get("AWSAccessKeyId"); id != "" {
		return id, q.Get("x-amz-security-token"), true
	}

	return "", "", false
}
