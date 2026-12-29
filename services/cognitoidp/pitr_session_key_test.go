package cognitoidp_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	cognitoidpsdk "github.com/aws/aws-sdk-go-v2/service/cognitoidentityprovider"
	"github.com/aws/aws-sdk-go-v2/service/cognitoidentityprovider/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const pitrTestKeyARN = "arn:aws:kms:us-east-1:000000000000:key/1234abcd-12ab-34cd-56ef-1234567890ab"

type fakeKeyState struct{ disabled atomic.Bool }

var errFakeKeyDisabled = errors.New("key is disabled")

func (f *fakeKeyState) KeyUsable(_ context.Context, _ string) error {
	if f.disabled.Load() {
		return errFakeKeyDisabled
	}

	return nil
}

func TestPointInTimeRecovery_CustomerManagedKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		disableAt string
		wantCode  string
		wantState types.RestoreStatusType
	}{
		{name: "enabled", wantState: types.RestoreStatusTypePreviewGenerated},
		{name: "disabled before initiate", disableAt: "initiate", wantCode: "InvalidParameterException"},
		{
			name:      "disabled during preview",
			disableAt: "preview",
			wantState: types.RestoreStatusTypePreviewGenerationFailed,
		},
		{name: "disabled before start", disableAt: "start", wantCode: "InvalidParameterException",
			wantState: types.RestoreStatusTypePreviewGenerated},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newPitrEnv(t)
			key := &fakeKeyState{}
			env.backend.SetKeyStateChecker(key)

			out, err := env.client.CreateUserPool(t.Context(), &cognitoidpsdk.CreateUserPoolInput{
				PoolName: aws.String("cmk"), UserPoolTier: types.UserPoolTierTypeEssentials,
				KeyConfiguration: &types.KeyConfigurationType{
					KeyType: types.EncryptionKeyTypeCustomerManagedKey, KmsKeyArn: aws.String(pitrTestKeyARN),
				},
			})
			require.NoError(t, err)

			pool := aws.ToString(out.UserPool.Id)

			env.advance(time.Hour)

			if tt.disableAt == "initiate" {
				key.disabled.Store(true)
			}

			init, err := env.initiate(t, pool, env.now().Add(-30*time.Minute))
			if tt.disableAt == "initiate" {
				require.Error(t, err)
				assert.Equal(t, tt.wantCode, pitrErrCode(err))

				return
			}

			require.NoError(t, err)

			id := aws.ToString(init.Restoration.RestoreId)

			if tt.disableAt == "preview" {
				key.disabled.Store(true)
			}

			env.advance(time.Minute)
			assert.Equal(t, tt.wantState, env.status(t, pool, id))

			if tt.disableAt != "start" {
				return
			}

			key.disabled.Store(true)

			_, err = env.client.StartPointInTimeRecovery(t.Context(), &cognitoidpsdk.StartPointInTimeRecoveryInput{
				UserPoolId: aws.String(pool), RestoreId: aws.String(id),
			})
			require.Error(t, err)
			assert.Equal(t, tt.wantCode, pitrErrCode(err))
		})
	}
}

func TestPointInTimeRecovery_SessionOnlyMFASetupPaused(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		paused bool
	}{
		{name: "paused", paused: true},
		{name: "not paused", paused: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newPitrEnv(t)
			pool := env.pool(t, types.UserPoolTierTypeEssentials)

			_, err := env.client.SetUserPoolMfaConfig(t.Context(), &cognitoidpsdk.SetUserPoolMfaConfigInput{
				UserPoolId: aws.String(pool), MfaConfiguration: types.UserPoolMfaTypeOn,
				SoftwareTokenMfaConfiguration: &types.SoftwareTokenMfaConfigType{Enabled: true},
			})
			require.NoError(t, err)

			app, err := env.client.CreateUserPoolClient(t.Context(), &cognitoidpsdk.CreateUserPoolClientInput{
				UserPoolId: aws.String(pool), ClientName: aws.String("c"),
			})
			require.NoError(t, err)

			clientID := aws.ToString(app.UserPoolClient.ClientId)

			_, err = env.client.SignUp(t.Context(), &cognitoidpsdk.SignUpInput{
				ClientId: aws.String(clientID), Username: aws.String("bob"), Password: aws.String("Pass1234!"),
			})
			require.NoError(t, err)

			_, err = env.client.AdminConfirmSignUp(t.Context(), &cognitoidpsdk.AdminConfirmSignUpInput{
				UserPoolId: aws.String(pool), Username: aws.String("bob"),
			})
			require.NoError(t, err)

			auth, err := env.client.InitiateAuth(t.Context(), &cognitoidpsdk.InitiateAuthInput{
				AuthFlow: types.AuthFlowTypeUserPasswordAuth, ClientId: aws.String(clientID),
				AuthParameters: map[string]string{"USERNAME": "bob", "PASSWORD": "Pass1234!"},
			})
			require.NoError(t, err)
			require.Equal(t, types.ChallengeNameTypeMfaSetup, auth.ChallengeName)

			if tt.paused {
				env.advance(time.Hour)

				_, err = env.initiate(t, pool, env.now().Add(-30*time.Minute))
				require.NoError(t, err)
			}

			_, err = env.client.AssociateSoftwareToken(t.Context(), &cognitoidpsdk.AssociateSoftwareTokenInput{
				Session: auth.Session,
			})

			if tt.paused {
				require.Error(t, err)
				assert.Equal(t, "ConcurrentModificationException", pitrErrCode(err))

				return
			}

			require.NoError(t, err)
		})
	}
}
