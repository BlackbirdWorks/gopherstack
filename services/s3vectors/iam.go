package s3vectors

import (
	"encoding/json/v2"
	"net/http"
	"strings"

	"github.com/blackbirdworks/gopherstack/pkgs/httputils"
	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
)

// IAMResourceARN returns the vector bucket or index ARN a request addresses, or "" when it names none.
func (h *Handler) IAMResourceARN(r *http.Request, account, region string) string {
	if _, params := h.server.Operation(r); params["resourceArn"] != "" {
		return params["resourceArn"]
	}

	if r.Method != http.MethodPost {
		return ""
	}

	body, err := httputils.ReadBody(r)
	if err != nil || len(body) == 0 {
		return ""
	}

	var ref indexRef
	if err = json.Unmarshal(body, &ref, jsonx.V1()); err != nil {
		return ""
	}

	sc := scope{account: account, region: region}

	switch {
	case ref.IndexArn != "":
		return ref.IndexArn
	case ref.VectorBucketArn != "" && ref.IndexName != "":
		return ref.VectorBucketArn + "/index/" + ref.IndexName
	case ref.VectorBucketArn != "":
		return ref.VectorBucketArn
	case ref.VectorBucketName != "" && ref.IndexName != "":
		return indexARN(sc, ref.VectorBucketName, ref.IndexName)
	case ref.VectorBucketName != "":
		return bucketARN(sc, ref.VectorBucketName)
	}

	return ""
}

// ResourcePolicy returns the bucket policy governing a vector bucket or index ARN, or "" when there is none.
func (b *InMemoryBackend) ResourcePolicy(resourceARN string) string {
	parsed, ok := parseARN(resourceARN)
	if !ok {
		return ""
	}

	rest, found := strings.CutPrefix(parsed.resource, "bucket/")
	if !found {
		return ""
	}

	name, _, _ := strings.Cut(rest, "/")

	b.mu.RLock("ResourcePolicy")
	defer b.mu.RUnlock()

	if bk, exists := b.buckets.Get(bucketID(parsed.account, parsed.region, name)); exists {
		return bk.Policy
	}

	return ""
}
