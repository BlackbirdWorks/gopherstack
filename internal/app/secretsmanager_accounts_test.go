package app

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/organizations"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	smtypes "github.com/aws/aws-sdk-go-v2/service/secretsmanager/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	outsiderAccount = "999999999999"
)

func (f *scpFixture) secrets(t *testing.T, c scpCaller) *secretsmanager.Client {
	t.Helper()

	return secretsmanager.NewFromConfig(scpConfig(t, f.srv.URL, c.key, c.secret, "us-east-1", c.account))
}

func (f *scpFixture) addMember(t *testing.T, name string) string {
	t.Helper()

	st, err := f.orgs.CreateAccount(t.Context(), &organizations.CreateAccountInput{
		AccountName: aws.String(name), Email: aws.String(name + "@example.com"),
	})
	require.NoError(t, err)

	return aws.ToString(st.CreateAccountStatus.AccountId)
}

func TestSecretsManagerAccountIsolation(t *testing.T) {
	t.Parallel()

	f := newSCPFixture(t, false)
	owner := f.secrets(t, f.adminUser(t, f.accountID, "owner"))
	other := f.secrets(t, f.adminUser(t, outsiderAccount, "other"))

	created, err := owner.CreateSecret(t.Context(), &secretsmanager.CreateSecretInput{
		Name: aws.String("db"), SecretString: aws.String("owner-value"),
	})
	require.NoError(t, err)

	secretARN := aws.ToString(created.ARN)

	tests := []struct {
		call    func() error
		name    string
		wantErr string
	}{
		{name: "get by name", wantErr: "ResourceNotFoundException", call: func() error {
			_, e := other.GetSecretValue(t.Context(), &secretsmanager.GetSecretValueInput{SecretId: aws.String("db")})

			return e
		}},
		{name: "tag by name", wantErr: "ResourceNotFoundException", call: func() error {
			_, e := other.TagResource(t.Context(), &secretsmanager.TagResourceInput{
				SecretId: aws.String("db"), Tags: []smtypes.Tag{{Key: aws.String("k"), Value: aws.String("v")}},
			})

			return e
		}},
		{name: "rotate by name", wantErr: "ResourceNotFoundException", call: func() error {
			_, e := other.RotateSecret(t.Context(), &secretsmanager.RotateSecretInput{SecretId: aws.String("db")})

			return e
		}},
		{name: "delete by name", wantErr: "ResourceNotFoundException", call: func() error {
			_, e := other.DeleteSecret(t.Context(), &secretsmanager.DeleteSecretInput{SecretId: aws.String("db")})

			return e
		}},
		{name: "get by arn without grant", wantErr: "AccessDenied", call: func() error {
			_, e := other.GetSecretValue(
				t.Context(),
				&secretsmanager.GetSecretValueInput{SecretId: aws.String(secretARN)},
			)

			return e
		}},
		{name: "delete by arn without grant", wantErr: "AccessDenied", call: func() error {
			_, e := other.DeleteSecret(t.Context(), &secretsmanager.DeleteSecretInput{SecretId: aws.String(secretARN)})

			return e
		}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			callErr := tc.call()
			require.Error(t, callErr)
			assert.Contains(t, callErr.Error(), tc.wantErr)
		})
	}

	t.Run("list shows only own secrets", func(t *testing.T) {
		t.Parallel()

		out, listErr := other.ListSecrets(t.Context(), &secretsmanager.ListSecretsInput{})
		require.NoError(t, listErr)

		for _, s := range out.SecretList {
			assert.NotEqual(t, secretARN, aws.ToString(s.ARN))
		}
	})
}

func TestSecretsManagerCrossAccountGrant(t *testing.T) {
	t.Parallel()

	f := newSCPFixture(t, false)
	owner := f.secrets(t, f.adminUser(t, f.accountID, "owner"))
	other := f.secrets(t, f.adminUser(t, outsiderAccount, "other"))

	created, err := owner.CreateSecret(t.Context(), &secretsmanager.CreateSecretInput{
		Name: aws.String("shared"), SecretString: aws.String("owner-value"),
	})
	require.NoError(t, err)

	_, err = other.CreateSecret(t.Context(), &secretsmanager.CreateSecretInput{
		Name: aws.String("shared"), SecretString: aws.String("other-value"),
	})
	require.NoError(t, err)

	_, err = owner.PutResourcePolicy(t.Context(), &secretsmanager.PutResourcePolicyInput{
		SecretId: aws.String("shared"),
		ResourcePolicy: aws.String(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow",` +
			`"Principal":{"AWS":"arn:aws:iam::` + outsiderAccount + `:root"},` +
			`"Action":"secretsmanager:GetSecretValue","Resource":"*"}]}`),
	})
	require.NoError(t, err)

	byARN, err := other.GetSecretValue(t.Context(), &secretsmanager.GetSecretValueInput{SecretId: created.ARN})
	require.NoError(t, err)
	assert.Equal(t, "owner-value", aws.ToString(byARN.SecretString))

	byName, err := other.GetSecretValue(
		t.Context(),
		&secretsmanager.GetSecretValueInput{SecretId: aws.String("shared")},
	)
	require.NoError(t, err)
	assert.Equal(t, "other-value", aws.ToString(byName.SecretString))

	_, err = other.DeleteSecret(t.Context(), &secretsmanager.DeleteSecretInput{SecretId: created.ARN})
	require.ErrorContains(t, err, "AccessDenied")
}

func TestAssociateCrossAccountReplicaSameOrgDefault(t *testing.T) {
	t.Parallel()

	tests := []struct {
		replicaAccount func(t *testing.T, f *scpFixture) string
		name           string
		wantErr        string
		withOrg        bool
		noRestriction  bool
	}{
		{name: "same organization", withOrg: true, replicaAccount: func(t *testing.T, f *scpFixture) string {
			t.Helper()

			return f.addMember(t, "sibling")
		}},
		{name: "different organization", withOrg: true, wantErr: "InvalidRequestException",
			replicaAccount: func(*testing.T, *scpFixture) string { return outsiderAccount }},
		{name: "no organization", wantErr: "InvalidRequestException",
			replicaAccount: func(*testing.T, *scpFixture) string { return "222222222222" }},
		{name: "no organization with no restriction", noRestriction: true,
			replicaAccount: func(*testing.T, *scpFixture) string { return "222222222222" }},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var f *scpFixture
			if tc.withOrg {
				f = newSCPFixture(t, false)
			} else {
				srv, _, iamBk := newSCPServer(t, false)
				f = &scpFixture{srv: srv, iamBk: iamBk}
			}

			primaryAccount := "111111111111"
			if tc.withOrg {
				primaryAccount = f.accountID
			}

			replicaAccount := tc.replicaAccount(t, f)
			primary := f.secrets(t, f.adminUser(t, primaryAccount, "primary"))
			replica := f.secrets(t, f.adminUser(t, replicaAccount, "replica"))

			p, err := primary.CreateSecret(t.Context(), &secretsmanager.CreateSecretInput{
				Name: aws.String("db"), SecretString: aws.String("v1"),
			})
			require.NoError(t, err)

			r, err := replica.CreateSecret(t.Context(), &secretsmanager.CreateSecretInput{
				Name: aws.String(
					"db-replica",
				),
				KmsKeyId:               aws.String("arn:aws:kms:us-east-1:" + replicaAccount + ":key/k"),
				CrossAccountPrimaryARN: p.ARN,
			})
			require.NoError(t, err)

			in := &secretsmanager.AssociateCrossAccountReplicaInput{SecretId: p.ARN, CrossAccountReplicaARN: r.ARN}
			if tc.noRestriction {
				in.ReplicaRestriction = smtypes.ReplicaRestrictionTypeNoRestriction
			}

			out, err := primary.AssociateCrossAccountReplica(t.Context(), in)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, smtypes.StatusTypeInSync, out.ReplicationStatus)
		})
	}
}
