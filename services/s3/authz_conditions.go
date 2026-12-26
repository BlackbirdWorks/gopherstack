package s3

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk_s3 "github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/blackbirdworks/gopherstack/pkgs/config"
	"github.com/blackbirdworks/gopherstack/services/iam"
)

type policyCondKey struct{}

const (
	boolTrue  = "true"
	boolFalse = "false"
)

// policyHeaderKeys lists request headers that feed same-named s3:* condition keys.
func policyHeaderKeys() []string {
	return []string{
		"x-amz-acl",
		"x-amz-server-side-encryption",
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

func (h *S3Handler) existingObjectTags(ctx context.Context, bucket, key string) map[string]string {
	out, err := h.Backend.GetObjectTagging(ctx, &sdk_s3.GetObjectTaggingInput{
		Bucket: aws.String(bucket), Key: aws.String(key),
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
// ones do. extra overlays form-field values for POST uploads.
func (h *S3Handler) requestConditionContext(
	ctx context.Context, r *http.Request, who caller, bucket, key string, extra map[string]string,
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

	if r.TLS != nil {
		if v := tlsVersionString(r.TLS.Version); v != "" {
			kv["s3:tlsversion"] = v
		}
	}

	addAuthKeys(kv, r, who)
	h.addTagKeys(ctx, kv, r, bucket, key)

	for k, v := range extra {
		kv[strings.ToLower(k)] = v
	}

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

func addAuthKeys(kv map[string]string, r *http.Request, who caller) {
	if who.anonymous {
		return
	}

	switch {
	case isPostFormRequest(r):
		kv["s3:authtype"] = "POST"
	case isPresignedRequest(r):
		kv["s3:authtype"] = "REST-QUERY-STRING"
		if isSigV2QueryPresign(r) {
			kv["s3:signatureversion"] = "AWS"
		} else {
			kv["s3:signatureversion"] = sigV4Algorithm
		}
	default:
		kv["s3:authtype"] = "REST-HEADER"
		if strings.HasPrefix(r.Header.Get("Authorization"), sigV2AuthPrefix) {
			kv["s3:signatureversion"] = "AWS"
		} else {
			kv["s3:signatureversion"] = sigV4Algorithm
		}
	}
}

// addTagKeys fills s3:RequestObjectTag/<k> from x-amz-tagging and
// s3:ExistingObjectTag/<k> from the stored object, the latter only when the
// stored policy references it.
func (h *S3Handler) addTagKeys(ctx context.Context, kv map[string]string, r *http.Request, bucket, key string) {
	if t := r.Header.Get("X-Amz-Tagging"); t != "" {
		if vals, err := url.ParseQuery(t); err == nil {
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

	for k, v := range h.existingObjectTags(ctx, bucket, key) {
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
