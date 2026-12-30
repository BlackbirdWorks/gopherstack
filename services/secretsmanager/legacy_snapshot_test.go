package secretsmanager_test

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	"github.com/blackbirdworks/gopherstack/services/secretsmanager"
)

// testdata/snapshot_default_account_legacy.json was written by the pre-scoping backend on origin/main.
func TestRestoreSnapshotFromPreScopingBackend(t *testing.T) {
	t.Parallel()

	data, err := os.ReadFile("testdata/snapshot_default_account_legacy.json")
	require.NoError(t, err)

	b := secretsmanager.NewInMemoryBackend()
	t.Cleanup(b.StopRotationScheduler)
	require.NoError(t, b.Restore(t.Context(), data))

	east := t.Context()
	west := secretsmanager.WithRegion(east, "us-west-2")
	member := awsmeta.Set(east, &awsmeta.Metadata{Account: "222222222222", Region: "us-east-1"})

	tests := []struct {
		ctx     context.Context
		name    string
		secret  string
		want    string
		wantErr bool
	}{
		{name: "east by name", ctx: east, secret: "legacy/db", want: "v1"},
		{name: "west by name", ctx: west, secret: "legacy/west", want: "w1"},
		{name: "east secret not in west", ctx: west, secret: "legacy/db", wantErr: true},
		{name: "member account sees nothing", ctx: member, secret: "legacy/db", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			out, getErr := b.GetSecretValue(tc.ctx, &secretsmanager.GetSecretValueInput{SecretID: tc.secret})
			if tc.wantErr {
				require.Error(t, getErr)

				return
			}

			require.NoError(t, getErr)
			assert.Equal(t, tc.want, out.SecretString)
			assert.Contains(t, out.ARN, ":000000000000:secret:"+tc.secret)
		})
	}

	desc, err := b.DescribeSecret(east, &secretsmanager.DescribeSecretInput{SecretID: "legacy/db"})
	require.NoError(t, err)
	assert.Equal(t, "old", desc.Description)
	require.Len(t, desc.Tags, 1)
	assert.Equal(t, "prod", desc.Tags[0].Value)

	list, err := b.ListSecrets(east, &secretsmanager.ListSecretsInput{})
	require.NoError(t, err)
	require.Len(t, list.SecretList, 1)
	assert.Equal(t, "legacy/db", list.SecretList[0].Name)

	policy, err := b.GetResourcePolicy(east, &secretsmanager.GetResourcePolicyInput{SecretID: "legacy/db"})
	require.NoError(t, err)
	assert.JSONEq(t, `{"Version":"2012-10-17","Statement":[]}`, policy.ResourcePolicy)

	again := secretsmanager.NewInMemoryBackend()
	t.Cleanup(again.StopRotationScheduler)
	require.NoError(t, again.Restore(t.Context(), b.Snapshot(east)))

	out, err := again.GetSecretValue(west, &secretsmanager.GetSecretValueInput{SecretID: "legacy/west"})
	require.NoError(t, err)
	assert.Equal(t, "w1", out.SecretString)
}
