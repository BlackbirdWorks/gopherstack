package integration_test

import (
	"io"
	"net/http"
	"net/url"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ssooidcsdk "github.com/aws/aws-sdk-go-v2/service/ssooidc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIntegration_SSOOIDC_DeviceFlowErrors(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	tests := []struct {
		name     string
		action   string
		wantCode string
		grants   []string
	}{
		{name: "denied", action: "deny", grants: []string{ssoDeviceGrant}, wantCode: "AccessDeniedException"},
		{name: "pending", grants: []string{ssoDeviceGrant}, wantCode: "AuthorizationPendingException"},
		{name: "grant not registered", grants: []string{"refresh_token"}, wantCode: "UnauthorizedClientException"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := ssooidcsdk.NewFromConfig(newSDKConfig(t), func(o *ssooidcsdk.Options) {
				o.BaseEndpoint = aws.String(endpoint)
			})
			ctx := t.Context()

			reg, err := client.RegisterClient(ctx, &ssooidcsdk.RegisterClientInput{
				ClientName: aws.String("it-oidc-" + tt.name), ClientType: aws.String("public"), GrantTypes: tt.grants,
			})
			require.NoError(t, err)

			dev, err := client.StartDeviceAuthorization(ctx, &ssooidcsdk.StartDeviceAuthorizationInput{
				ClientId: reg.ClientId, ClientSecret: reg.ClientSecret,
				StartUrl: aws.String("https://it.awsapps.com/start"),
			})
			if tt.name == "grant not registered" {
				assert.Equal(t, tt.wantCode, awsErrorCode(err))

				return
			}

			require.NoError(t, err)

			if tt.action != "" {
				q := url.Values{"user_code": {aws.ToString(dev.UserCode)}, "action": {tt.action}}
				req, reqErr := http.NewRequestWithContext(
					ctx,
					http.MethodGet,
					endpoint+"/_gopherstack/sso/device?"+q.Encode(),
					nil,
				)
				require.NoError(t, reqErr)

				resp, doErr := noKeepAliveClient().Do(req)
				require.NoError(t, doErr)

				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			}

			_, err = client.CreateToken(ctx, &ssooidcsdk.CreateTokenInput{
				ClientId: reg.ClientId, ClientSecret: reg.ClientSecret,
				GrantType: aws.String(ssoDeviceGrant), DeviceCode: dev.DeviceCode,
			})
			assert.Equal(t, tt.wantCode, awsErrorCode(err))
		})
	}
}

func TestIntegration_SSOOIDC_ClientValidation(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	client := ssooidcsdk.NewFromConfig(newSDKConfig(t), func(o *ssooidcsdk.Options) {
		o.BaseEndpoint = aws.String(endpoint)
	})

	_, err := client.StartDeviceAuthorization(t.Context(), &ssooidcsdk.StartDeviceAuthorizationInput{
		ClientId: aws.String(
			"nope",
		), ClientSecret: aws.String("nope"), StartUrl: aws.String("https://it.awsapps.com/start"),
	})
	assert.Equal(t, "InvalidClientException", awsErrorCode(err))

	_, err = client.CreateToken(t.Context(), &ssooidcsdk.CreateTokenInput{
		ClientId: aws.String("nope"), ClientSecret: aws.String("nope"), GrantType: aws.String("refresh_token"),
		RefreshToken: aws.String("nope"),
	})
	assert.Equal(t, "InvalidClientException", awsErrorCode(err))
}
