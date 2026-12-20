package integration_test

import (
	"bytes"
	"encoding/base32"
	"encoding/base64"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	iamsdk "github.com/aws/aws-sdk-go-v2/service/iam"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/cespare/xxhash/v2"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/zeebo/xxh3"

	"github.com/blackbirdworks/gopherstack/pkgs/totp"
)

func TestIntegration_S3_Parity_XXHashChecksums(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	client := createS3Client(t)
	ctx := t.Context()
	bucket := "xxh-" + uuid.NewString()
	body := []byte("xxhash parity body")

	_, err := client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)

	h64 := xxhash.New()
	_, _ = h64.Write(body)
	h3 := xxh3.New()
	_, _ = h3.Write(body)
	h128 := xxh3.New128()
	_, _ = h128.Write(body)

	tests := []struct {
		put  func(in *s3.PutObjectInput)
		got  func(o *s3.HeadObjectOutput) *string
		name string
		want string
	}{
		{
			name: "xxhash64", want: base64.StdEncoding.EncodeToString(h64.Sum(nil)),
			put: func(in *s3.PutObjectInput) {
				in.ChecksumXXHASH64 = aws.String(base64.StdEncoding.EncodeToString(h64.Sum(nil)))
			},
			got: func(o *s3.HeadObjectOutput) *string { return o.ChecksumXXHASH64 },
		},
		{
			name: "xxhash3", want: base64.StdEncoding.EncodeToString(h3.Sum(nil)),
			put: func(in *s3.PutObjectInput) {
				in.ChecksumXXHASH3 = aws.String(base64.StdEncoding.EncodeToString(h3.Sum(nil)))
			},
			got: func(o *s3.HeadObjectOutput) *string { return o.ChecksumXXHASH3 },
		},
		{
			name: "xxhash128", want: base64.StdEncoding.EncodeToString(h128.Sum(nil)),
			put: func(in *s3.PutObjectInput) {
				in.ChecksumXXHASH128 = aws.String(base64.StdEncoding.EncodeToString(h128.Sum(nil)))
			},
			got: func(o *s3.HeadObjectOutput) *string { return o.ChecksumXXHASH128 },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			key := "k-" + tt.name
			in := &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(body)}
			tt.put(in)

			_, putErr := client.PutObject(ctx, in)
			require.NoError(t, putErr)

			head, headErr := client.HeadObject(ctx, &s3.HeadObjectInput{
				Bucket: aws.String(bucket), Key: aws.String(key), ChecksumMode: types.ChecksumModeEnabled,
			})
			require.NoError(t, headErr)
			assert.Equal(t, tt.want, aws.ToString(tt.got(head)))
		})
	}

	_, err = client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(bucket), Key: aws.String("bad"), Body: bytes.NewReader(body),
		ChecksumXXHASH64: aws.String(base64.StdEncoding.EncodeToString(make([]byte, 8))),
	})
	require.ErrorContains(t, err, "BadDigest")
}

func TestIntegration_S3_Parity_MFADeleteToken(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	client := createS3Client(t)
	iamc := createIAMClient(t)
	ctx := t.Context()
	bucket := "mfa-" + uuid.NewString()
	user := "mfa-user-" + uuid.NewString()[:8]

	_, err := iamc.CreateUser(ctx, &iamsdk.CreateUserInput{UserName: aws.String(user)})
	require.NoError(t, err)

	dev, err := iamc.CreateVirtualMFADevice(ctx, &iamsdk.CreateVirtualMFADeviceInput{
		VirtualMFADeviceName: aws.String("dev-" + uuid.NewString()[:8]),
	})
	require.NoError(t, err)

	serial := aws.ToString(dev.VirtualMFADevice.SerialNumber)
	seed := string(dev.VirtualMFADevice.Base32StringSeed)
	_, err = base32.StdEncoding.WithPadding(base32.NoPadding).DecodeString(seed)
	require.NoError(t, err, "Base32StringSeed must hold base32 text")

	_, err = iamc.EnableMFADevice(ctx, &iamsdk.EnableMFADeviceInput{
		UserName: aws.String(user), SerialNumber: aws.String(serial),
		AuthenticationCode1: aws.String("111111"), AuthenticationCode2: aws.String("222222"),
	})
	require.NoError(t, err)

	code, err := totp.Generate(seed, time.Now())
	require.NoError(t, err)
	good := serial + " " + code

	_, err = client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)

	cfg := &types.VersioningConfiguration{
		Status: types.BucketVersioningStatusEnabled, MFADelete: types.MFADeleteEnabled,
	}

	_, err = client.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{
		Bucket: aws.String(bucket), VersioningConfiguration: cfg,
	})
	require.ErrorContains(t, err, "AccessDenied")

	_, err = client.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{
		Bucket: aws.String(bucket), VersioningConfiguration: cfg, MFA: aws.String(serial + " 00000a"),
	})
	require.ErrorContains(t, err, "AccessDenied")

	_, err = client.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{
		Bucket: aws.String(bucket), VersioningConfiguration: cfg, MFA: aws.String(good),
	})
	require.NoError(t, err)

	put, err := client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(bucket), Key: aws.String("k"), Body: strings.NewReader("v"),
	})
	require.NoError(t, err)

	del := &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String("k"), VersionId: put.VersionId}
	_, err = client.DeleteObject(ctx, del)
	require.ErrorContains(t, err, "AccessDenied")

	del.MFA = aws.String(good)
	_, err = client.DeleteObject(ctx, del)
	require.NoError(t, err)
}

func TestIntegration_S3_Parity_BucketNamespaceAndPolicyConfirm(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	client := createS3Client(t)
	ctx := t.Context()
	suffix := "-000000000000-us-east-1-an"
	good := "ns" + strings.ToLower(uuid.NewString()[:8]) + suffix

	_, err := client.CreateBucket(ctx, &s3.CreateBucketInput{
		Bucket: aws.String(good), BucketNamespace: types.BucketNamespaceAccountRegional,
	})
	require.NoError(t, err)

	_, err = client.CreateBucket(ctx, &s3.CreateBucketInput{
		Bucket: aws.String(
			"ns" + strings.ToLower(uuid.NewString()[:8]),
		), BucketNamespace: types.BucketNamespaceAccountRegional,
	})
	require.ErrorContains(t, err, "InvalidBucketName")

	policy := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*",` +
		`"Action":"s3:PutBucketPolicy","Resource":"arn:aws:s3:::` + good + `"}]}`

	_, err = client.PutBucketPolicy(ctx, &s3.PutBucketPolicyInput{Bucket: aws.String(good), Policy: aws.String(policy)})
	require.ErrorContains(t, err, "InvalidRequest")

	_, err = client.PutBucketPolicy(ctx, &s3.PutBucketPolicyInput{
		Bucket: aws.String(good), Policy: aws.String(policy), ConfirmRemoveSelfBucketAccess: aws.Bool(true),
	})
	require.NoError(t, err)
}
