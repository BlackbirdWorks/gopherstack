package sts_test

import (
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscfg "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	stssdk "github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	"github.com/blackbirdworks/gopherstack/services/sts"
)

func TestGetSessionTokenKeepsCallerAccount(t *testing.T) {
	t.Parallel()

	h := sts.NewHandler(sts.NewInMemoryBackend())
	e := echo.New()
	e.Use(func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error {
			req := c.Request()
			c.SetRequest(req.WithContext(awsmeta.Set(req.Context(), awsmeta.FromRequest(req, "us-east-1"))))

			return next(c)
		}
	})

	registry := service.NewRegistry()
	require.NoError(t, registry.Register(h))
	e.Use(service.NewServiceRouter(registry).RouteHandler())

	srv := httptest.NewServer(e)
	t.Cleanup(srv.Close)

	client := func(key, secret, token string) *stssdk.Client {
		cfg, err := awscfg.LoadDefaultConfig(t.Context(), awscfg.WithRegion("us-east-1"),
			awscfg.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(key, secret, token)))
		require.NoError(t, err)

		return stssdk.NewFromConfig(cfg, func(o *stssdk.Options) { o.BaseEndpoint = aws.String(srv.URL) })
	}

	tests := []struct {
		name        string
		accessKey   string
		wantAccount string
		wantArn     string
	}{
		{
			name: "default account root", accessKey: "test",
			wantAccount: "000000000000", wantArn: "arn:aws:iam::000000000000:root",
		},
		{
			name: "member account root", accessKey: "222222222222",
			wantAccount: "222222222222", wantArn: "arn:aws:iam::222222222222:root",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sess, err := client(tt.accessKey, "secret", "").GetSessionToken(t.Context(), &stssdk.GetSessionTokenInput{})
			require.NoError(t, err)

			who, err := client(
				aws.ToString(sess.Credentials.AccessKeyId), aws.ToString(sess.Credentials.SecretAccessKey),
				aws.ToString(sess.Credentials.SessionToken),
			).GetCallerIdentity(t.Context(), &stssdk.GetCallerIdentityInput{})
			require.NoError(t, err)

			assert.Equal(t, tt.wantAccount, aws.ToString(who.Account))
			assert.Equal(t, tt.wantArn, aws.ToString(who.Arn))
		})
	}
}
