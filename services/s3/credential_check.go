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

	if h.defersCredentialCheck(r) {
		return ctx, true
	}

	id, token, ok := requestAccessKey(r)

	return h.checkAccessKey(ctx, w, r, id, token, ok)
}

// defersCredentialCheck reports whether r is exactly a request handlePostObject
// serves: a form POST with no query or Authorization header addressed to a bucket
// (path or virtual-hosted style) and no key. Its credentials are in the form body
// and checked there; every other request is checked up front.
func (h *S3Handler) defersCredentialCheck(r *http.Request) bool {
	if !isPostFormRequest(r) || r.URL.RawQuery != "" || r.Header.Get("Authorization") != "" {
		return false
	}

	bucket, key, err := h.parseBucketAndKey(r)

	return err == nil && bucket != "" && key == ""
}

// postFormAccessKey extracts the access key from a POST form's x-amz-credential
// (SigV4) or AWSAccessKeyId (SigV2) field, names matched case-insensitively.
func postFormAccessKey(fields map[string]string) (string, string, bool) {
	var cred, v2, token string

	for k, v := range fields {
		switch strings.ToLower(k) {
		case "x-amz-credential":
			cred = v
		case fieldAWSAccessKeyID:
			v2 = v
		case "x-amz-security-token":
			token = v
		}
	}

	if cred != "" {
		id, _, _ := strings.Cut(cred, "/")

		return id, token, id != ""
	}

	return v2, token, v2 != ""
}

func (h *S3Handler) checkAccessKey(
	ctx context.Context, w http.ResponseWriter, r *http.Request, id, token string, ok bool,
) (context.Context, bool) {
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
