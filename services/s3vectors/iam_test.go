package s3vectors_test

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk "github.com/aws/aws-sdk-go-v2/service/s3vectors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/s3vectors"
)

const (
	iamBucketARN = "arn:aws:s3vectors:us-east-1:000000000000:bucket/bkt1"
	iamIndexARN  = iamBucketARN + "/index/idx1"
)

func TestIAMResourceARN(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		method string
		path   string
		body   string
		want   string
	}{
		{
			name:   "bucket name",
			method: http.MethodPost,
			path:   "/GetVectorBucket",
			body:   `{"vectorBucketName":"bkt1"}`,
			want:   iamBucketARN,
		},
		{
			name: "index name", method: http.MethodPost, path: "/GetIndex",
			body: `{"vectorBucketName":"bkt1","indexName":"idx1"}`, want: iamIndexARN,
		},
		{
			name:   "index arn",
			method: http.MethodPost,
			path:   "/GetIndex",
			body:   `{"indexArn":"` + iamIndexARN + `"}`,
			want:   iamIndexARN,
		},
		{
			name: "bucket arn and index", method: http.MethodPost, path: "/PutVectors",
			body: `{"vectorBucketArn":"` + iamBucketARN + `","indexName":"idx1"}`, want: iamIndexARN,
		},
		{name: "tags", method: http.MethodGet, path: "/tags/" + url.PathEscape(iamBucketARN), want: iamBucketARN},
		{name: "list buckets", method: http.MethodPost, path: "/ListVectorBuckets", body: `{}`},
		{name: "bad body", method: http.MethodPost, path: "/GetIndex", body: `nope`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			h := s3vectors.NewHandler(s3vectors.NewInMemoryBackend("000000000000", "us-east-1"))
			req := httptest.NewRequest(tt.method, tt.path, strings.NewReader(tt.body))

			assert.Equal(t, tt.want, h.IAMResourceARN(req, "000000000000", "us-east-1"))
		})
	}
}

func TestResourcePolicy(t *testing.T) {
	t.Parallel()

	f := newFixture(t)
	f.bucket(t, "bkt1")
	f.bucket(t, "plain")
	f.index(t, "bkt1", "idx1", "euclidean", 2)

	doc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*",` +
		`"Action":"s3vectors:*","Resource":"*"}]}`
	_, err := f.client.PutVectorBucketPolicy(t.Context(), &sdk.PutVectorBucketPolicyInput{
		VectorBucketName: aws.String("bkt1"), Policy: aws.String(doc),
	})
	require.NoError(t, err)

	tests := []struct {
		name string
		arn  string
		want string
	}{
		{name: "bucket", arn: iamBucketARN, want: doc},
		{name: "index uses bucket policy", arn: iamIndexARN, want: doc},
		{name: "bucket without policy", arn: "arn:aws:s3vectors:us-east-1:000000000000:bucket/plain"},
		{name: "unknown bucket", arn: "arn:aws:s3vectors:us-east-1:000000000000:bucket/none"},
		{name: "other account", arn: "arn:aws:s3vectors:us-east-1:111111111111:bucket/bkt1"},
		{name: "foreign service", arn: "arn:aws:s3:::bkt1"},
		{name: "not an arn", arn: "bkt1"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, f.backend.ResourcePolicy(tt.arn))
		})
	}
}
