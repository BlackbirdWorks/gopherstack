package secretsmanager_test

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/secretsmanager"
)

func TestResourcePolicyOperationsHonourPolicyName(t *testing.T) {
	t.Parallel()

	tests := []struct {
		policyName *string
		wantErr    error
		name       string
	}{
		{name: "omitted", policyName: nil},
		{name: "default", policyName: aws.String("default")},
		{name: "other name", policyName: aws.String("other"), wantErr: secretsmanager.ErrInvalidParameter},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			b := secretsmanager.NewInMemoryBackend()
			t.Cleanup(b.StopRotationScheduler)

			_, err := b.CreateSecret(ctx, &secretsmanager.CreateSecretInput{Name: "s", SecretString: "v"})
			require.NoError(t, err)

			_, err = b.PutResourcePolicy(ctx, &secretsmanager.PutResourcePolicyInput{
				SecretID: "s", ResourcePolicy: validResourcePolicyDoc,
			})
			require.NoError(t, err)

			put, err := b.PutResourcePolicy(ctx, &secretsmanager.PutResourcePolicyInput{
				SecretID: "s", ResourcePolicy: validResourcePolicyDoc, PolicyName: tt.policyName,
			})
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
				assert.Equal(t, "default", put.PolicyName)
			}

			del, err := b.DeleteResourcePolicy(ctx, &secretsmanager.DeleteResourcePolicyInput{
				SecretID: "s", PolicyName: tt.policyName,
			})
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				got, getErr := b.GetResourcePolicy(ctx, &secretsmanager.GetResourcePolicyInput{SecretID: "s"})
				require.NoError(t, getErr)
				assert.NotEmpty(t, got.ResourcePolicy, "a rejected delete leaves the default policy in place")

				return
			}

			require.NoError(t, err)
			assert.Equal(t, "default", del.PolicyName)
		})
	}
}

func TestGetResourcePolicyUnknownNameIsNotFound(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	b := secretsmanager.NewInMemoryBackend()
	t.Cleanup(b.StopRotationScheduler)

	_, err := b.CreateSecret(ctx, &secretsmanager.CreateSecretInput{Name: "s", SecretString: "v"})
	require.NoError(t, err)

	_, err = b.GetResourcePolicy(ctx, &secretsmanager.GetResourcePolicyInput{
		SecretID: "s", PolicyName: aws.String("other"),
	})
	require.ErrorIs(t, err, secretsmanager.ErrSecretNotFound)

	got, err := b.GetResourcePolicy(ctx, &secretsmanager.GetResourcePolicyInput{
		SecretID: "s", PolicyName: aws.String("default"),
	})
	require.NoError(t, err)
	assert.Equal(t, "default", got.PolicyName)
}
