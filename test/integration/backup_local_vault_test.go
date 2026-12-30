package integration_test

import (
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	backupsdk "github.com/aws/aws-sdk-go-v2/service/backup"
	"github.com/aws/smithy-go"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIntegration_Backup_CreateLocalBackupVault(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	client := createBackupClient(t)
	ctx := t.Context()

	const (
		appliance = "arn:aws:backup-gateway:us-east-1:000000000000:appliance/app-0123456789"
		key       = "arn:aws:kms:us-east-1:000000000000:key/11111111-2222-3333-4444-555555555555"
	)

	name := "it-local-" + uuid.NewString()[:8]
	token := uuid.NewString()

	t.Cleanup(func() {
		cleanupCtx, cancel := cleanupContext(t)
		defer cancel()

		_, _ = client.DeleteBackupVault(cleanupCtx,
			&backupsdk.DeleteBackupVaultInput{BackupVaultName: aws.String(name)})
	})

	in := &backupsdk.CreateLocalBackupVaultInput{
		BackupVaultName: aws.String(name), ApplianceArn: aws.String(appliance), EncryptionKeyArn: aws.String(key),
		CreatorRequestId: aws.String(token),
	}

	created, err := client.CreateLocalBackupVault(ctx, in)
	require.NoError(t, err)
	assert.Equal(t, name, aws.ToString(created.BackupVaultName))
	assert.Contains(t, aws.ToString(created.BackupVaultArn), ":backup-vault:"+name)
	require.NotNil(t, created.CreationDate)

	again, err := client.CreateLocalBackupVault(ctx, in)
	require.NoError(t, err)
	assert.Equal(t, aws.ToString(created.BackupVaultArn), aws.ToString(again.BackupVaultArn))

	desc, err := client.DescribeBackupVault(ctx, &backupsdk.DescribeBackupVaultInput{BackupVaultName: aws.String(name)})
	require.NoError(t, err)
	assert.Equal(t, appliance, aws.ToString(desc.ApplianceArn))
	assert.Equal(t, key, aws.ToString(desc.EncryptionKeyArn))

	_, err = client.CreateLocalBackupVault(ctx, &backupsdk.CreateLocalBackupVaultInput{
		BackupVaultName: aws.String(name), ApplianceArn: aws.String(appliance), EncryptionKeyArn: aws.String(key),
		CreatorRequestId: aws.String(uuid.NewString()),
	})
	require.Error(t, err)

	apiErr, ok := errors.AsType[smithy.APIError](err)
	require.True(t, ok)
	assert.Equal(t, "AlreadyExistsException", apiErr.ErrorCode())

	_, err = client.CreateLocalBackupVault(ctx, &backupsdk.CreateLocalBackupVaultInput{
		BackupVaultName: aws.String("it-bad-" + uuid.NewString()[:8]), ApplianceArn: aws.String("not-an-arn"),
		EncryptionKeyArn: aws.String(key),
	})
	require.Error(t, err)

	apiErr, ok = errors.AsType[smithy.APIError](err)
	require.True(t, ok)
	assert.Equal(t, "InvalidParameterValueException", apiErr.ErrorCode())
}
