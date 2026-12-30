package backup_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/backup"
)

type fsxWithSettings struct {
	*fakeFSx
	settings backup.FileSystemRestore
}

func (f *fsxWithSettings) FileSystemSettings(string) (backup.FileSystemRestore, bool) {
	return f.settings, true
}

func TestGetRecoveryPointRestoreMetadata_CapturedSettings(t *testing.T) {
	t.Parallel()

	const (
		ec2Arn = "arn:aws:ec2:us-east-1:123456789012:instance/i-1"
		rdsArn = "arn:aws:rds:us-east-1:123456789012:db:db-1"
		cfnArn = "arn:aws:cloudformation:us-east-1:123456789012:stack/orig/abc"
		tsArn  = "arn:aws:timestream:us-east-1:123456789012:database/srcdb/table/srctbl"
		efsArn = "arn:aws:elasticfilesystem:us-east-1:123456789012:file-system/fs-1"
		fsxArn = "arn:aws:fsx:us-east-1:123456789012:file-system/fs-0123"
		sgwArn = "arn:aws:storagegateway:us-east-1:123456789012:gateway/sgw-1/volume/vol-1"
		auArn  = "arn:aws:rds:us-east-1:123456789012:cluster:aur-1"
		rsArn  = "arn:aws:redshift:us-east-1:123456789012:cluster:rs-1"
	)

	tests := []struct {
		want         map[string]string
		name         string
		resourceType string
		resourceArn  string
	}{
		{
			name: "ec2", resourceType: "EC2", resourceArn: ec2Arn,
			want: map[string]string{"InstanceType": "t2.micro", "SubnetId": "subnet-1"},
		},
		{
			name: "rds", resourceType: "RDS", resourceArn: rdsArn,
			want: map[string]string{"DBInstanceIdentifier": "db-1", "DBInstanceClass": "db.t3.micro"},
		},
		{
			name: "cloudformation", resourceType: "CloudFormation", resourceArn: cfnArn,
			want: map[string]string{"StackName": "orig-restored"},
		},
		{
			name: "timestream", resourceType: "Timestream", resourceArn: tsArn,
			want: map[string]string{"TableName": "srctbl-restored", "DatabaseName": "srcdb"},
		},
		{
			name: "efs", resourceType: "EFS", resourceArn: efsArn,
			want: map[string]string{
				"PerformanceMode": "generalPurpose", "ThroughputMode": "bursting", "Encrypted": "false",
			},
		},
		{
			name: "fsx", resourceType: "FSx", resourceArn: fsxArn,
			want: map[string]string{
				"KmsKeyId": "key-1", "SubnetIds": `["subnet-a","subnet-b"]`, "SecurityGroupIds": `["sg-0a1b2c3d"]`,
			},
		},
		{
			name: "storage gateway", resourceType: "Storage Gateway", resourceArn: sgwArn,
			want: map[string]string{"GatewayArn": "arn:aws:storagegateway:us-east-1:123456789012:gateway/sgw-1"},
		},
		{
			name: "aurora", resourceType: "Aurora", resourceArn: auArn,
			want: map[string]string{"DBClusterIdentifier": "aur-1-restored"},
		},
		{
			name: "redshift", resourceType: "Redshift", resourceArn: rsArn,
			want: map[string]string{"ClusterIdentifier": "rs-1-restored"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := newTestBackend(t)
			b.SetInstanceService(&fakeInstances{}, "us-east-1", "123456789012")
			b.SetDBInstanceService(&fakeDBInstances{})
			b.SetStackService(&fakeStackRecorder{})
			b.SetTableService(&fakeTableRecorder{})
			b.SetFileSystemService(&fakeFileSystems{}, "us-east-1", "123456789012")
			b.SetFSxService(&fsxWithSettings{
				fakeFSx: &fakeFSx{backups: map[string]string{}, existing: "fs-0123", restoreID: "fs-9999"},
				settings: backup.FileSystemRestore{
					KmsKeyID: "key-1", SubnetIDs: []string{"subnet-a", "subnet-b"},
					SecurityGroupIDs: []string{"sg-0a1b2c3d"},
				},
			})
			b.SetStorageGatewayRegion("us-east-1", "123456789012")
			b.SetClusterService("Aurora", newFakeClusters("aur-1"))
			b.SetClusterService("Redshift", newFakeClusters("rs-1"))

			v := mustVault(t, b, "vault")
			rp := completedRecoveryPoint(t, b, v.BackupVaultName, tt.resourceArn, tt.resourceType)

			got, err := b.GetRecoveryPointRestoreMetadata(v.BackupVaultName, rp)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)

			job, err := b.StartRestoreJob(rp, testRole, tt.resourceType, got)
			require.NoError(t, err)
			assert.Equal(t, "COMPLETED", job.Status, job.StatusMessage)
		})
	}
}
