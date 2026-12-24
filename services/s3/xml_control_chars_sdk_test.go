package s3_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscfg "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	sdk_s3 "github.com/aws/aws-sdk-go-v2/service/s3"
	sdk_types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/sdktest"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
)

func TestSDKListedControlCharKeyRoundTrips(t *testing.T) {
	t.Parallel()

	const key = "a\x01b"

	list := func(op string) func(t *testing.T, c *sdk_s3.Client, enc sdk_types.EncodingType) (string, error) {
		return func(t *testing.T, c *sdk_s3.Client, enc sdk_types.EncodingType) (string, error) {
			t.Helper()

			bkt := aws.String("sdk-bkt")

			switch op {
			case "v2":
				out, err := c.ListObjectsV2(t.Context(), &sdk_s3.ListObjectsV2Input{Bucket: bkt, EncodingType: enc})
				if err != nil {
					return "", err
				}

				return aws.ToString(out.Contents[0].Key), nil
			case "v1":
				out, err := c.ListObjects(t.Context(), &sdk_s3.ListObjectsInput{Bucket: bkt, EncodingType: enc})
				if err != nil {
					return "", err
				}

				return aws.ToString(out.Contents[0].Key), nil
			default:
				in := &sdk_s3.ListObjectVersionsInput{Bucket: bkt, EncodingType: enc}
				out, err := c.ListObjectVersions(t.Context(), in)
				if err != nil {
					return "", err
				}

				return aws.ToString(out.Versions[0].Key), nil
			}
		}
	}

	tests := []struct {
		list    func(t *testing.T, c *sdk_s3.Client, enc sdk_types.EncodingType) (string, error)
		name    string
		enc     sdk_types.EncodingType
		wantErr string
	}{
		{name: "v2 url", list: list("v2"), enc: sdk_types.EncodingTypeUrl},
		{name: "v1 url", list: list("v1"), enc: sdk_types.EncodingTypeUrl},
		{name: "versions url", list: list("versions"), enc: sdk_types.EncodingTypeUrl},
		{name: "v2 plain", list: list("v2"), wantErr: "illegal character code U+0001"},
		{name: "v1 plain", list: list("v1"), wantErr: "illegal character code U+0001"},
		{name: "versions plain", list: list("versions"), wantErr: "illegal character code U+0001"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			handler, _ := newTestHandler(t)
			e := echo.New()
			registry := service.NewRegistry()
			require.NoError(t, registry.Register(handler))
			e.Use(service.NewServiceRouter(registry).RouteHandler())
			srv := httptest.NewServer(e)
			t.Cleanup(srv.Close)

			cfg, err := awscfg.LoadDefaultConfig(
				t.Context(),
				awscfg.WithRegion("us-east-1"),
				awscfg.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("AK", "SK", "")),
			)
			require.NoError(t, err)

			c := sdk_s3.NewFromConfig(cfg, func(o *sdk_s3.Options) {
				o.UsePathStyle = true
				o.BaseEndpoint = aws.String(srv.URL)
				o.HTTPClient = sdktest.PlainBodyHTTPClient()
			})

			_, err = c.CreateBucket(t.Context(), &sdk_s3.CreateBucketInput{Bucket: aws.String("sdk-bkt")})
			require.NoError(t, err)
			_, err = c.PutObject(t.Context(), &sdk_s3.PutObjectInput{
				Bucket: aws.String("sdk-bkt"), Key: aws.String(key), Body: http.NoBody,
			})
			require.NoError(t, err)

			listed, err := tt.list(t, c, tt.enc)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, "a%01b", listed)

			decoded, err := url.QueryUnescape(listed)
			require.NoError(t, err)
			assert.Equal(t, key, decoded)

			in := &sdk_s3.GetObjectInput{Bucket: aws.String("sdk-bkt"), Key: aws.String(decoded)}

			got, err := c.GetObject(t.Context(), in)
			require.NoError(t, err)

			_, err = io.Copy(io.Discard, got.Body)
			require.NoError(t, err)
			require.NoError(t, got.Body.Close())
		})
	}
}
