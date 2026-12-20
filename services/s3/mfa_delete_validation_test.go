package s3_test

import (
	"encoding/base64"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscfg "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	sdk_s3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/sdktest"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	"github.com/blackbirdworks/gopherstack/pkgs/totp"
	"github.com/blackbirdworks/gopherstack/services/iam"
	"github.com/blackbirdworks/gopherstack/services/s3"
)

func newConfiguredS3Client(t *testing.T, configure func(h *s3.S3Handler)) *sdk_s3.Client {
	t.Helper()

	handler, _ := newTestHandler(t)
	configure(handler)

	e := echo.New()
	registry := service.NewRegistry()
	require.NoError(t, registry.Register(handler))
	e.Use(service.NewServiceRouter(registry).RouteHandler())

	srv := httptest.NewServer(e)
	t.Cleanup(srv.Close)

	cfg, err := awscfg.LoadDefaultConfig(
		t.Context(),
		awscfg.WithRegion("us-east-1"),
		awscfg.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("test", "test", "")),
	)
	require.NoError(t, err)

	return sdk_s3.NewFromConfig(cfg, func(o *sdk_s3.Options) {
		o.UsePathStyle = true
		o.BaseEndpoint = aws.String(srv.URL)
		o.HTTPClient = sdktest.PlainBodyHTTPClient()
	})
}

// mfaFixture wires a real IAM backend holding an enabled virtual MFA device.
type mfaFixture struct {
	iam    *iam.InMemoryBackend
	serial string
	seed   string
}

func newMFAFixture(t *testing.T) mfaFixture {
	t.Helper()

	b := iam.NewInMemoryBackend()
	_, err := b.CreateUser("root-user", "/", "")
	require.NoError(t, err)

	dev, err := b.CreateVirtualMFADeviceFull("dev", "/")
	require.NoError(t, err)
	require.NoError(t, b.EnableMFADevice("root-user", dev.SerialNumber, "123456", "654321"))

	raw, err := base64.StdEncoding.DecodeString(dev.Base32StringSeed)
	require.NoError(t, err)

	return mfaFixture{iam: b, serial: dev.SerialNumber, seed: string(raw)}
}

func TestMFADeleteTokenValidation(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)

	tests := []struct {
		mfa     func(f mfaFixture) string
		name    string
		wantErr string
	}{
		{name: "valid code", mfa: func(f mfaFixture) string {
			c, _ := totp.Generate(f.seed, now)

			return f.serial + " " + c
		}},
		{name: "adjacent step", mfa: func(f mfaFixture) string {
			c, _ := totp.Generate(f.seed, now.Add(-30*time.Second))

			return f.serial + " " + c
		}},
		{name: "wrong code", wantErr: "Invalid MFA One Time Pass Code", mfa: func(f mfaFixture) string {
			c, _ := totp.Generate(f.seed, now.Add(10*time.Minute))

			return f.serial + " " + c
		}},
		{name: "unknown device", wantErr: "Invalid MFA One Time Pass Code", mfa: func(mfaFixture) string {
			return "arn:aws:iam::000000000000:mfa/nope 123456"
		}},
		{name: "foreign account", wantErr: "Invalid MFA One Time Pass Code", mfa: func(f mfaFixture) string {
			c, _ := totp.Generate(f.seed, now)

			return "arn:aws:iam::111111111111:mfa/dev " + c
		}},
		{name: "malformed", wantErr: "Invalid MFA One Time Pass Code", mfa: func(f mfaFixture) string {
			return f.serial
		}},
		{name: "missing", wantErr: "Mfa Authentication must be used", mfa: func(mfaFixture) string { return "" }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			f := newMFAFixture(t)
			client := newConfiguredS3Client(t, func(h *s3.S3Handler) {
				h.SetMFAValidator(f.iam)
				h.SetClock(func() time.Time { return now })
			})
			ctx := t.Context()

			_, err := client.CreateBucket(ctx, &sdk_s3.CreateBucketInput{Bucket: aws.String("mfa-bucket")})
			require.NoError(t, err)

			mfa := tt.mfa(f)

			if mfa != "" {
				_, err = client.PutBucketVersioning(ctx, &sdk_s3.PutBucketVersioningInput{
					Bucket: aws.String("mfa-bucket"), MFA: aws.String(mfa),
					VersioningConfiguration: &types.VersioningConfiguration{
						Status: types.BucketVersioningStatusEnabled, MFADelete: types.MFADeleteEnabled,
					},
				})
			} else {
				_, err = client.PutBucketVersioning(ctx, &sdk_s3.PutBucketVersioningInput{
					Bucket: aws.String("mfa-bucket"),
					VersioningConfiguration: &types.VersioningConfiguration{
						Status: types.BucketVersioningStatusEnabled, MFADelete: types.MFADeleteEnabled,
					},
				})
			}

			if tt.wantErr != "" {
				require.ErrorContains(t, err, "AccessDenied")
				require.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)

			got, err := client.GetBucketVersioning(ctx, &sdk_s3.GetBucketVersioningInput{
				Bucket: aws.String("mfa-bucket"),
			})
			require.NoError(t, err)
			assert.Equal(t, types.MFADeleteStatusEnabled, got.MFADelete)
		})
	}
}

func TestMFADeletePermanentDelete(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)

	tests := []struct {
		del  func(c *sdk_s3.Client, mfa *string, version string) error
		name string
	}{
		{name: "delete version", del: func(c *sdk_s3.Client, mfa *string, v string) error {
			_, err := c.DeleteObject(t.Context(), &sdk_s3.DeleteObjectInput{
				Bucket: aws.String("mfa-del-bucket"), Key: aws.String("k"), VersionId: aws.String(v), MFA: mfa,
			})

			return err
		}},
		{name: "delete objects", del: func(c *sdk_s3.Client, mfa *string, v string) error {
			_, err := c.DeleteObjects(t.Context(), &sdk_s3.DeleteObjectsInput{
				Bucket: aws.String("mfa-del-bucket"), MFA: mfa,
				Delete: &types.Delete{
					Objects: []types.ObjectIdentifier{{Key: aws.String("k"), VersionId: aws.String(v)}},
				},
			})

			return err
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			f := newMFAFixture(t)
			client := newConfiguredS3Client(t, func(h *s3.S3Handler) {
				h.SetMFAValidator(f.iam)
				h.SetClock(func() time.Time { return now })
			})
			ctx := t.Context()
			code, err := totp.Generate(f.seed, now)
			require.NoError(t, err)
			good := f.serial + " " + code

			_, err = client.CreateBucket(ctx, &sdk_s3.CreateBucketInput{Bucket: aws.String("mfa-del-bucket")})
			require.NoError(t, err)
			_, err = client.PutBucketVersioning(ctx, &sdk_s3.PutBucketVersioningInput{
				Bucket: aws.String("mfa-del-bucket"), MFA: aws.String(good),
				VersioningConfiguration: &types.VersioningConfiguration{
					Status: types.BucketVersioningStatusEnabled, MFADelete: types.MFADeleteEnabled,
				},
			})
			require.NoError(t, err)

			put, err := client.PutObject(ctx, &sdk_s3.PutObjectInput{
				Bucket: aws.String("mfa-del-bucket"), Key: aws.String("k"), Body: nil,
			})
			require.NoError(t, err)
			version := aws.ToString(put.VersionId)

			require.ErrorContains(t, tt.del(client, nil, version), "AccessDenied")
			require.ErrorContains(
				t,
				tt.del(client, aws.String(f.serial+" 000000"), version),
				"Invalid MFA One Time Pass Code",
			)
			require.NoError(t, tt.del(client, aws.String(good), version))

			_, err = client.HeadObject(ctx, &sdk_s3.HeadObjectInput{
				Bucket: aws.String("mfa-del-bucket"), Key: aws.String("k"), VersionId: aws.String(version),
			})
			require.Error(t, err)
		})
	}
}
