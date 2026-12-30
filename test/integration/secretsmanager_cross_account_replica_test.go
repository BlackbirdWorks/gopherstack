package integration_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/kms"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	smtypes "github.com/aws/aws-sdk-go-v2/service/secretsmanager/types"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func createSecretsManagerClientForAccount(t *testing.T, account string) *secretsmanager.Client {
	t.Helper()

	cfg, err := config.LoadDefaultConfig(
		t.Context(),
		config.WithRegion("us-east-1"),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(account, "test", "")),
	)
	require.NoError(t, err)

	return secretsmanager.NewFromConfig(cfg, func(o *secretsmanager.Options) {
		o.BaseEndpoint = aws.String(endpoint)
	})
}

func TestIntegration_SecretsManager_CrossAccountReplica(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	ctx := t.Context()
	primary := createSecretsManagerClient(t)
	replica := createSecretsManagerClientForAccount(t, "222222222222")

	key, err := createKMSClient(t).CreateKey(ctx, &kms.CreateKeyInput{})
	require.NoError(t, err)

	name := "xacct-" + uuid.NewString()

	p, err := primary.CreateSecret(ctx, &secretsmanager.CreateSecretInput{
		Name: aws.String(name), SecretString: aws.String("v1"),
	})
	require.NoError(t, err)

	r, err := replica.CreateSecret(ctx, &secretsmanager.CreateSecretInput{
		Name: aws.String(name + "-replica"), KmsKeyId: key.KeyMetadata.Arn, CrossAccountPrimaryARN: p.ARN,
	})
	require.NoError(t, err)

	assoc, err := primary.AssociateCrossAccountReplica(ctx, &secretsmanager.AssociateCrossAccountReplicaInput{
		SecretId: p.ARN, CrossAccountReplicaARN: r.ARN,
		ReplicaRestriction: smtypes.ReplicaRestrictionTypeNoRestriction,
	})
	require.NoError(t, err)
	assert.Equal(t, smtypes.StatusTypeInSync, assoc.ReplicationStatus)

	got, err := replica.GetSecretValue(ctx, &secretsmanager.GetSecretValueInput{SecretId: r.ARN})
	require.NoError(t, err)
	assert.Equal(t, "v1", aws.ToString(got.SecretString))

	_, err = primary.DisassociateCrossAccountReplica(ctx, &secretsmanager.DisassociateCrossAccountReplicaInput{
		SecretId: p.ARN, CrossAccountReplicaARN: r.ARN,
	})
	require.NoError(t, err)

	d, err := replica.DescribeSecret(ctx, &secretsmanager.DescribeSecretInput{SecretId: r.ARN})
	require.NoError(t, err)
	require.NotNil(t, d.CrossAccountPrimary)
	assert.Equal(t, smtypes.StatusTypeDetached, d.CrossAccountPrimary.ReplicationStatus)

	for _, c := range []*secretsmanager.Client{primary, replica} {
		_, _ = c.DeleteSecret(ctx, &secretsmanager.DeleteSecretInput{
			SecretId: aws.String(name), ForceDeleteWithoutRecovery: aws.Bool(true),
		})
	}
}
