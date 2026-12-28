package s3

import (
	"context"
	"crypto/hmac"
	"encoding/hex"
	"net/http"
	"strings"

	"github.com/blackbirdworks/gopherstack/pkgs/httputils"
)

type postForm struct {
	policy, signature, algorithm, credential string
	v2Key, v2Signature                       string
}

func newPostForm(fields map[string]string) postForm {
	var f postForm

	for k, v := range fields {
		switch strings.ToLower(k) {
		case "policy":
			f.policy = v
		case "x-amz-signature":
			f.signature = v
		case "x-amz-algorithm":
			f.algorithm = v
		case "x-amz-credential":
			f.credential = v
		case fieldAWSAccessKeyID:
			f.v2Key = v
		case "signature":
			f.v2Signature = v
		}
	}

	return f
}

func (f postForm) signedV4() bool { return f.signature != "" }

func (f postForm) signed() bool { return f.signedV4() || f.signedV2() }

func (f postForm) signedV2() bool { return f.v2Key != "" && f.v2Signature != "" }

// authenticatePost runs the credential check and signature verification for a
// form upload, before the key, policy or bucket are looked at. It writes the error
// response and returns false on rejection; the returned context carries the
// access key's secret.
func (h *S3Handler) authenticatePost(
	ctx context.Context, w http.ResponseWriter, r *http.Request, fields map[string]string,
) (context.Context, bool) {
	if h.creds.Enabled() {
		id, token, ok := postFormAccessKey(fields)

		var allowed bool

		if ctx, allowed = h.checkAccessKey(ctx, w, r, id, token, ok); !allowed {
			return ctx, false
		}
	}

	form := newPostForm(fields)
	if h.creds.Enabled() && !form.signed() && ctx.Value(signingSecretKey{}) != nil {
		WriteError(ctx, w, r, ErrAccessDenied)

		return ctx, false
	}

	if form.signed() && h.effectiveSecret(ctx) != "" && !h.verifyPostSignature(ctx, w, r, form) {
		return ctx, false
	}

	return ctx, true
}

// authorizePost evaluates the policy conditions and bucket-policy/ACL authorization
// for an authenticated form upload. It writes the error response and returns false
// on rejection.
func (h *S3Handler) authorizePost(
	ctx context.Context, w http.ResponseWriter, r *http.Request,
	bucket, key string, fields map[string]string, size int64,
) bool {
	form := newPostForm(fields)
	signed := form.signed()

	if form.policy != "" {
		if e := evalPostPolicy(form.policy, postPolicyInput{
			fields: fields, bucket: bucket, key: key, size: size, now: h.now(),
		}); e != nil {
			e.write(w, r)

			return false
		}
	}

	who := caller{anonymous: !signed}
	cond := form.conditions(fields)

	if err := h.authorizeObjectAccessAs(ctx, r, bucket, key, actionPutObject, who, cond); err != nil {
		WriteError(ctx, w, r, err)

		return false
	}

	return true
}

// verifyPostSignature checks a SigV4 POST signature: hex(HMAC(signingKey, base64 policy)).
// SigV2 forms are structure-checked only, like SigV2 header auth.
func (h *S3Handler) verifyPostSignature(
	ctx context.Context, w http.ResponseWriter, r *http.Request, f postForm,
) bool {
	if !f.signedV4() {
		return true
	}

	parts := strings.Split(f.credential, "/")
	if f.policy == "" || len(parts) < minPresignCredentialParts || f.algorithm != sigV4Algorithm {
		h.writeSignatureError(ctx, w, r, "The authorization form is malformed.")

		return false
	}

	n := len(parts)
	key := derivePresignSigningKey(h.effectiveSecret(ctx), parts[n-4], parts[n-3], parts[n-2])
	want := hex.EncodeToString(hmacSHA256Bytes(key, f.policy))

	if !hmac.Equal([]byte(want), []byte(strings.ToLower(f.signature))) {
		httputils.WriteS3ErrorResponse(ctx, w, r, ErrorResponse{
			Code: errSignatureMismatch,
			Message: "The request signature we calculated does not match the signature you provided. " +
				"Check your key and signing method.",
		}, http.StatusForbidden)

		return false
	}

	return true
}
