package integration_test

import (
	"io"
	"net/http"
	"net/url"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	identitystoresdk "github.com/aws/aws-sdk-go-v2/service/identitystore"
	ssosdk "github.com/aws/aws-sdk-go-v2/service/sso"
	ssoadminsdk "github.com/aws/aws-sdk-go-v2/service/ssoadmin"
	ssoadmintypes "github.com/aws/aws-sdk-go-v2/service/ssoadmin/types"
	ssooidcsdk "github.com/aws/aws-sdk-go-v2/service/ssooidc"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const ssoDeviceGrant = "urn:ietf:params:oauth:grant-type:device_code"

// ssoSignIn runs the device flow for userName and returns the access token.
func ssoSignIn(t *testing.T, oidc *ssooidcsdk.Client, userName string) string {
	t.Helper()

	ctx := t.Context()

	reg, err := oidc.RegisterClient(ctx, &ssooidcsdk.RegisterClientInput{
		ClientName: aws.String("it-" + userName), ClientType: aws.String("public"),
		GrantTypes: []string{ssoDeviceGrant, "refresh_token"},
	})
	require.NoError(t, err)

	dev, err := oidc.StartDeviceAuthorization(ctx, &ssooidcsdk.StartDeviceAuthorizationInput{
		ClientId: reg.ClientId, ClientSecret: reg.ClientSecret, StartUrl: aws.String("https://it.awsapps.com/start"),
	})
	require.NoError(t, err)

	token := func() (*ssooidcsdk.CreateTokenOutput, error) {
		return oidc.CreateToken(ctx, &ssooidcsdk.CreateTokenInput{
			ClientId: reg.ClientId, ClientSecret: reg.ClientSecret,
			GrantType: aws.String(ssoDeviceGrant), DeviceCode: dev.DeviceCode,
		})
	}

	_, err = token()
	assert.Equal(t, "AuthorizationPendingException", awsErrorCode(err))

	q := url.Values{"user_code": {aws.ToString(dev.UserCode)}, "action": {"approve"}, "user": {userName}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/_gopherstack/sso/device?"+q.Encode(), nil)
	require.NoError(t, err)

	resp, err := noKeepAliveClient().Do(req)
	require.NoError(t, err)

	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	require.Equal(t, http.StatusOK, resp.StatusCode)

	out, err := token()
	require.NoError(t, err)
	assert.Equal(t, "Bearer", aws.ToString(out.TokenType))

	again, err := token()
	require.Error(t, err, "a device code is single use")
	assert.Nil(t, again)
	assert.Equal(t, "InvalidGrantException", awsErrorCode(err))

	refreshed, err := oidc.CreateToken(ctx, &ssooidcsdk.CreateTokenInput{
		ClientId: reg.ClientId, ClientSecret: reg.ClientSecret,
		GrantType: aws.String("refresh_token"), RefreshToken: out.RefreshToken,
	})
	require.NoError(t, err)
	assert.NotEmpty(t, aws.ToString(refreshed.AccessToken))

	return aws.ToString(out.AccessToken)
}

func TestIntegration_SSO_PortalAndOIDC(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	ctx := t.Context()
	cfg := newSDKConfig(t)
	admin := ssoadminsdk.NewFromConfig(cfg, func(o *ssoadminsdk.Options) { o.BaseEndpoint = aws.String(endpoint) })
	ids := createIdentityStoreClient(t)
	oidc := ssooidcsdk.NewFromConfig(cfg, func(o *ssooidcsdk.Options) { o.BaseEndpoint = aws.String(endpoint) })
	portal := ssosdk.NewFromConfig(cfg, func(o *ssosdk.Options) { o.BaseEndpoint = aws.String(endpoint) })

	inst, err := admin.CreateInstance(ctx, &ssoadminsdk.CreateInstanceInput{Name: aws.String("it-sso-portal")})
	require.NoError(t, err)

	instList, err := admin.ListInstances(ctx, &ssoadminsdk.ListInstancesInput{})
	require.NoError(t, err)

	var storeID *string

	for _, i := range instList.Instances {
		if aws.ToString(i.InstanceArn) == aws.ToString(inst.InstanceArn) {
			storeID = i.IdentityStoreId
		}
	}

	require.NotNil(t, storeID)

	userName := "it-sso-portal-" + uuid.NewString()
	user, err := ids.CreateUser(ctx, &identitystoresdk.CreateUserInput{
		IdentityStoreId: storeID, UserName: aws.String(userName), DisplayName: aws.String("Portal User"),
	})
	require.NoError(t, err)

	ps, err := admin.CreatePermissionSet(ctx, &ssoadminsdk.CreatePermissionSetInput{
		InstanceArn: inst.InstanceArn, Name: aws.String("ItPortalRole"),
	})
	require.NoError(t, err)

	const account = "555566667777"

	_, err = admin.CreateAccountAssignment(ctx, &ssoadminsdk.CreateAccountAssignmentInput{
		InstanceArn: inst.InstanceArn, PermissionSetArn: ps.PermissionSet.PermissionSetArn,
		TargetId: aws.String(account), TargetType: ssoadmintypes.TargetTypeAwsAccount,
		PrincipalId: user.UserId, PrincipalType: ssoadmintypes.PrincipalTypeUser,
	})
	require.NoError(t, err)

	_, err = portal.ListAccounts(ctx, &ssosdk.ListAccountsInput{AccessToken: aws.String("bogus")})
	assert.Equal(t, "UnauthorizedException", awsErrorCode(err))

	token := ssoSignIn(t, oidc, userName)

	accts, err := portal.ListAccounts(ctx, &ssosdk.ListAccountsInput{AccessToken: aws.String(token)})
	require.NoError(t, err)
	require.Len(t, accts.AccountList, 1)
	assert.Equal(t, account, aws.ToString(accts.AccountList[0].AccountId))

	roles, err := portal.ListAccountRoles(ctx, &ssosdk.ListAccountRolesInput{
		AccessToken: aws.String(token), AccountId: aws.String(account),
	})
	require.NoError(t, err)
	require.Len(t, roles.RoleList, 1)
	assert.Equal(t, "ItPortalRole", aws.ToString(roles.RoleList[0].RoleName))

	creds, err := portal.GetRoleCredentials(ctx, &ssosdk.GetRoleCredentialsInput{
		AccessToken: aws.String(token), AccountId: aws.String(account), RoleName: aws.String("ItPortalRole"),
	})
	require.NoError(t, err)
	assert.NotEmpty(t, aws.ToString(creds.RoleCredentials.AccessKeyId))
	assert.NotEmpty(t, aws.ToString(creds.RoleCredentials.SessionToken))
	assert.Positive(t, creds.RoleCredentials.Expiration)

	_, err = portal.GetRoleCredentials(ctx, &ssosdk.GetRoleCredentialsInput{
		AccessToken: aws.String(token), AccountId: aws.String(account), RoleName: aws.String("NoSuchRole"),
	})
	assert.Equal(t, "ResourceNotFoundException", awsErrorCode(err))

	_, err = portal.Logout(ctx, &ssosdk.LogoutInput{AccessToken: aws.String(token)})
	require.NoError(t, err)

	_, err = portal.ListAccounts(ctx, &ssosdk.ListAccountsInput{AccessToken: aws.String(token)})
	assert.Equal(t, "UnauthorizedException", awsErrorCode(err))
}
