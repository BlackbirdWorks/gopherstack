package s3_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk_s3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCreateBucketNamespace(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		bucket  string
		ns      types.BucketNamespace
		wantErr string
	}{
		{name: "global", bucket: "plain-bucket", ns: types.BucketNamespaceGlobal},
		{name: "unset", bucket: "plain-bucket-2"},
		{name: "regional ok", bucket: "demo-000000000000-us-east-1-an", ns: types.BucketNamespaceAccountRegional},
		{name: "regional wrong account", bucket: "demo-111111111111-us-east-1-an",
			ns: types.BucketNamespaceAccountRegional, wantErr: "InvalidBucketName"},
		{name: "regional wrong region", bucket: "demo-000000000000-eu-west-1-an",
			ns: types.BucketNamespaceAccountRegional, wantErr: "InvalidBucketName"},
		{name: "regional no suffix", bucket: "demo-bucket",
			ns: types.BucketNamespaceAccountRegional, wantErr: "InvalidBucketName"},
		{name: "regional empty prefix", bucket: "-000000000000-us-east-1-an",
			ns: types.BucketNamespaceAccountRegional, wantErr: "InvalidBucketName"},
		{name: "unknown namespace", bucket: "other-bucket", ns: types.BucketNamespace("bogus"),
			wantErr: "InvalidArgument"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := newRealS3ClientTest(t)

			_, err := client.CreateBucket(t.Context(), &sdk_s3.CreateBucketInput{
				Bucket: aws.String(tt.bucket), BucketNamespace: tt.ns,
			})
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)

			_, err = client.HeadBucket(t.Context(), &sdk_s3.HeadBucketInput{Bucket: aws.String(tt.bucket)})
			require.NoError(t, err)
		})
	}
}

func TestPutBucketPolicyConfirmRemoveSelfAccess(t *testing.T) {
	t.Parallel()

	const (
		denySelf = `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*",` +
			`"Action":"s3:PutBucketPolicy","Resource":"arn:aws:s3:::pol-bucket"}]}`
		denyWild = `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*",` +
			`"Action":"s3:*","Resource":"arn:aws:s3:::pol-bucket"}]}`
		denyOther = `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*",` +
			`"Action":"s3:GetObject","Resource":"arn:aws:s3:::pol-bucket/*"}]}`
		denyCond = `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*",` +
			`"Action":"s3:PutBucketPolicy","Resource":"arn:aws:s3:::pol-bucket",` +
			`"Condition":{"Bool":{"aws:SecureTransport":"false"}}}]}`
		allowAll = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*",` +
			`"Action":"s3:GetObject","Resource":"arn:aws:s3:::pol-bucket/*"}]}`
	)

	tests := []struct {
		confirm *bool
		name    string
		policy  string
		wantErr bool
	}{
		{name: "deny self rejected", policy: denySelf, wantErr: true},
		{name: "deny wildcard rejected", policy: denyWild, wantErr: true},
		{name: "deny self confirmed", policy: denySelf, confirm: aws.Bool(true)},
		{name: "deny self confirm false", policy: denySelf, confirm: aws.Bool(false), wantErr: true},
		{name: "deny other action", policy: denyOther},
		{name: "conditional deny skipped", policy: denyCond},
		{name: "allow only", policy: allowAll},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := newRealS3ClientTest(t)
			_, err := client.CreateBucket(t.Context(), &sdk_s3.CreateBucketInput{Bucket: aws.String("pol-bucket")})
			require.NoError(t, err)

			_, err = client.PutBucketPolicy(t.Context(), &sdk_s3.PutBucketPolicyInput{
				Bucket: aws.String("pol-bucket"), Policy: aws.String(tt.policy),
				ConfirmRemoveSelfBucketAccess: tt.confirm,
			})
			if tt.wantErr {
				require.ErrorContains(t, err, "InvalidRequest")

				return
			}

			require.NoError(t, err)

			got, err := client.GetBucketPolicy(
				t.Context(),
				&sdk_s3.GetBucketPolicyInput{Bucket: aws.String("pol-bucket")},
			)
			require.NoError(t, err)
			assert.JSONEq(t, tt.policy, aws.ToString(got.Policy))
		})
	}
}
