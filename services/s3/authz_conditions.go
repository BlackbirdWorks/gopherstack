package s3

import (
	"context"
	"crypto/tls"
	"maps"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk_s3 "github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/blackbirdworks/gopherstack/pkgs/config"
	"github.com/blackbirdworks/gopherstack/pkgs/ptrconv"
	"github.com/blackbirdworks/gopherstack/services/iam"
)

type policyCondKey struct{}

const (
	headerSSE  = "x-amz-server-side-encryption"
	sigV2Label = "AWS"
	boolTrue   = "true"
	boolFalse  = "false"
)

// policyHeaderKeys lists request headers that feed same-named s3:* condition keys.
func policyHeaderKeys() []string {
	return []string{
		"x-amz-acl",
		headerSSE,
		"x-amz-server-side-encryption-aws-kms-key-id",
		"x-amz-storage-class",
		"x-amz-content-sha256",
		"x-amz-copy-source",
		"x-amz-metadata-directive",
		"x-amz-object-lock-mode",
		"x-amz-object-lock-retain-until-date",
		"x-amz-object-lock-legal-hold",
		"x-amz-grant-read",
		"x-amz-grant-write",
		"x-amz-grant-full-control",
	}
}

// postConditions carries the condition values a POST form upload supplies.
// fields holds only allowlisted s3:* keys; TLS, auth and existing-tag keys stay
// server derived.
type postConditions struct {
	fields     map[string]string
	tagging    string
	sigVersion string
}

func postConditionFields() []string {
	return []string{
		"x-amz-acl",
		headerSSE,
		"x-amz-server-side-encryption-aws-kms-key-id",
		"x-amz-storage-class",
		"x-amz-object-lock-mode",
		"x-amz-object-lock-retain-until-date",
		"x-amz-object-lock-legal-hold",
		"x-amz-grant-read",
		"x-amz-grant-write",
		"x-amz-grant-full-control",
	}
}

func (f postForm) conditions(fields map[string]string) *postConditions {
	pc := &postConditions{fields: map[string]string{}}

	for k, v := range fields {
		lk := strings.ToLower(k)
		if slices.Contains(postConditionFields(), lk) {
			pc.fields["s3:"+lk] = v
		}

		if lk == "x-amz-tagging" {
			pc.tagging = v
		}
	}

	switch {
	case f.signedV4():
		pc.sigVersion = sigV4Algorithm
	case f.signedV2():
		pc.sigVersion = sigV2Label
	}

	return pc
}

func (h *S3Handler) existingObjectTags(ctx context.Context, bucket, key, versionID string) map[string]string {
	out, err := h.Backend.GetObjectTagging(ctx, &sdk_s3.GetObjectTaggingInput{
		Bucket: aws.String(bucket), Key: aws.String(key), VersionId: ptrconv.NilIfEmpty(versionID),
	})
	if err != nil {
		return nil
	}

	tags := make(map[string]string, len(out.TagSet))
	for _, t := range out.TagSet {
		tags[aws.ToString(t.Key)] = aws.ToString(t.Value)
	}

	return tags
}

// requestConditionContext builds the IAM condition context for an S3 request.
// Keys the emulator cannot know (principal ARN, user id, VPC and service-source
// keys) are left absent, so positive operators on them do not match and negated
// ones do. post supplies the condition values of a POST form upload.
func (h *S3Handler) requestConditionContext(
	ctx context.Context, r *http.Request, who caller, bucket, key string, post *postConditions,
) iam.ConditionContext {
	now := h.now().UTC()
	kv := map[string]string{
		"aws:referer":   r.Header.Get("Referer"),
		"aws:useragent": r.UserAgent(),
	}

	q := r.URL.Query()
	for _, p := range [][2]string{
		{"prefix", "s3:prefix"}, {"delimiter", "s3:delimiter"},
		{"max-keys", "s3:max-keys"}, {"versionId", "s3:versionid"},
	} {
		if q.Has(p[0]) {
			kv[p[1]] = q.Get(p[0])
		}
	}

	for _, name := range policyHeaderKeys() {
		if v := r.Header.Get(name); v != "" {
			kv["s3:"+name] = v
		}
	}

	if post != nil {
		maps.Copy(kv, post.fields)
	}

	if r.TLS != nil {
		if v := tlsVersionString(r.TLS.Version); v != "" {
			kv["s3:tlsversion"] = v
		}
	}

	addAuthKeys(kv, r, who, post)
	h.addTagKeys(ctx, kv, r, bucket, key, post)

	cc := iam.ConditionContext{
		Extra:           kv,
		SourceIP:        remoteHost(r),
		SecureTransport: boolFalse,
		CurrentTime:     now.Format("2006-01-02T15:04:05Z"),
		EpochTime:       strconv.FormatInt(now.Unix(), 10),
	}
	if r.TLS != nil {
		cc.SecureTransport = boolTrue
	}

	if !who.anonymous {
		cc.PrincipalAccount = config.DefaultAccountID
	}

	return cc
}

func addAuthKeys(kv map[string]string, r *http.Request, who caller, post *postConditions) {
	if who.anonymous {
		return
	}

	switch {
	case post != nil:
		kv["s3:authtype"] = "POST"
		if post.sigVersion != "" {
			kv["s3:signatureversion"] = post.sigVersion
		}
	case isPresignedRequest(r):
		kv["s3:authtype"] = "REST-QUERY-STRING"
		if isSigV2QueryPresign(r) {
			kv["s3:signatureversion"] = sigV2Label
		} else {
			kv["s3:signatureversion"] = sigV4Algorithm
		}
	default:
		kv["s3:authtype"] = "REST-HEADER"
		if strings.HasPrefix(r.Header.Get("Authorization"), sigV2AuthPrefix) {
			kv["s3:signatureversion"] = sigV2Label
		} else {
			kv["s3:signatureversion"] = sigV4Algorithm
		}
	}
}

// addTagKeys fills s3:RequestObjectTag/<k> from x-amz-tagging and
// s3:ExistingObjectTag/<k> from the stored object, the latter only when the
// stored policy references it.
func (h *S3Handler) addTagKeys(
	ctx context.Context, kv map[string]string, r *http.Request, bucket, key string, post *postConditions,
) {
	tagging := r.Header.Get("X-Amz-Tagging")
	if post != nil {
		tagging = post.tagging
	}

	if tagging != "" {
		if vals, err := url.ParseQuery(tagging); err == nil {
			for k, v := range vals {
				if len(v) > 0 {
					kv["s3:requestobjecttag/"+strings.ToLower(k)] = v[0]
				}
			}
		}
	}

	if key == "" {
		return
	}

	policy, err := h.Backend.GetBucketPolicy(ctx, bucket)
	if err != nil || !strings.Contains(strings.ToLower(policy), "s3:existingobjecttag/") {
		return
	}

	for k, v := range h.existingObjectTags(ctx, bucket, key, r.URL.Query().Get("versionId")) {
		kv["s3:existingobjecttag/"+strings.ToLower(k)] = v
	}
}

func remoteHost(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}

	return host
}

func tlsVersionString(v uint16) string {
	switch v {
	case tls.VersionTLS10:
		return "1"
	case tls.VersionTLS11:
		return "1.1"
	case tls.VersionTLS12:
		return "1.2"
	case tls.VersionTLS13:
		return "1.3"
	}

	return ""
}

func isPostFormRequest(r *http.Request) bool {
	return r.Method == http.MethodPost && strings.HasPrefix(r.Header.Get("Content-Type"), "multipart/form-data")
}
