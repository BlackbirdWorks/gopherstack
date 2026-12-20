package integration_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ec2sdk "github.com/aws/aws-sdk-go-v2/service/ec2"
	iamsdk "github.com/aws/aws-sdk-go-v2/service/iam"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3filessdk "github.com/aws/aws-sdk-go-v2/service/s3files"
	"github.com/aws/aws-sdk-go-v2/service/s3files/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIntegration_S3Files_FileSystemLifecycle(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	ctx := t.Context()
	bucket := "s3files-it-bucket"

	_, err := createS3Client(t).CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)

	ec2 := createEC2Client(t)

	vpc, err := ec2.CreateVpc(ctx, &ec2sdk.CreateVpcInput{CidrBlock: aws.String("10.88.0.0/16")})
	require.NoError(t, err)

	subnet, err := ec2.CreateSubnet(ctx, &ec2sdk.CreateSubnetInput{
		VpcId: vpc.Vpc.VpcId, CidrBlock: aws.String("10.88.1.0/24"), AvailabilityZone: aws.String("us-east-1a"),
	})
	require.NoError(t, err)

	role, err := createIAMClient(t).CreateRole(ctx, &iamsdk.CreateRoleInput{
		RoleName: aws.String("s3files-it-role"),
		AssumeRolePolicyDocument: aws.String(
			`{"Version":"2012-10-17","Statement":[{"Effect":"Allow",` +
				`"Principal":{"Service":"elasticfilesystem.amazonaws.com"},"Action":"sts:AssumeRole"}]}`,
		),
	})
	require.NoError(t, err)

	roleARN := role.Role.Arn

	client := s3filessdk.NewFromConfig(newSDKConfig(t), func(o *s3filessdk.Options) {
		o.BaseEndpoint = aws.String(endpoint)
	})

	_, err = client.CreateFileSystem(ctx, &s3filessdk.CreateFileSystemInput{
		Bucket: aws.String("arn:aws:s3:::no-such-bucket-it"), RoleArn: roleARN,
	})
	assert.Equal(t, "ValidationException", awsErrorCode(err))

	fs, err := client.CreateFileSystem(ctx, &s3filessdk.CreateFileSystemInput{
		Bucket:  aws.String("arn:aws:s3:::" + bucket),
		RoleArn: roleARN,
		Tags:    []types.Tag{{Key: aws.String("env"), Value: aws.String("it")}},
	})
	require.NoError(t, err)

	fsID := fs.FileSystemId

	got, err := client.GetFileSystem(ctx, &s3filessdk.GetFileSystemInput{FileSystemId: fsID})
	require.NoError(t, err)
	assert.Equal(t, types.LifeCycleStateAvailable, got.Status)

	list, err := client.ListFileSystems(ctx, &s3filessdk.ListFileSystemsInput{})
	require.NoError(t, err)
	assert.NotEmpty(t, list.FileSystems)

	mt, err := client.CreateMountTarget(ctx, &s3filessdk.CreateMountTargetInput{
		FileSystemId: fsID, SubnetId: subnet.Subnet.SubnetId,
	})
	require.NoError(t, err)

	gotMT, err := client.GetMountTarget(ctx, &s3filessdk.GetMountTargetInput{MountTargetId: mt.MountTargetId})
	require.NoError(t, err)
	assert.Equal(t, aws.ToString(fsID), aws.ToString(gotMT.FileSystemId))

	ap, err := client.CreateAccessPoint(ctx, &s3filessdk.CreateAccessPointInput{FileSystemId: fsID})
	require.NoError(t, err)

	aps, err := client.ListAccessPoints(ctx, &s3filessdk.ListAccessPointsInput{FileSystemId: fsID})
	require.NoError(t, err)
	assert.Len(t, aps.AccessPoints, 1)

	_, err = client.PutFileSystemPolicy(ctx, &s3filessdk.PutFileSystemPolicyInput{
		FileSystemId: fsID,
		Policy: aws.String(
			`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3files:*"}]}`,
		),
	})
	require.NoError(t, err)

	pol, err := client.GetFileSystemPolicy(ctx, &s3filessdk.GetFileSystemPolicyInput{FileSystemId: fsID})
	require.NoError(t, err)
	assert.Contains(t, aws.ToString(pol.Policy), "s3files:*")

	_, err = client.PutSynchronizationConfiguration(ctx, &s3filessdk.PutSynchronizationConfigurationInput{
		FileSystemId: fsID,
		ImportDataRules: []types.ImportDataRule{
			{Prefix: aws.String("hot/"), SizeLessThan: aws.Int64(1024), Trigger: types.ImportTriggerOnFileAccess},
		},
		ExpirationDataRules: []types.ExpirationDataRule{{DaysAfterLastAccess: aws.Int32(30)}},
	})
	require.NoError(t, err)

	sync, err := client.GetSynchronizationConfiguration(
		ctx,
		&s3filessdk.GetSynchronizationConfigurationInput{FileSystemId: fsID},
	)
	require.NoError(t, err)
	assert.Len(t, sync.ImportDataRules, 1)

	_, err = client.DeleteFileSystem(ctx, &s3filessdk.DeleteFileSystemInput{FileSystemId: fsID})
	assert.Equal(t, "ConflictException", awsErrorCode(err), "file system with children")

	_, err = client.DeleteAccessPoint(ctx, &s3filessdk.DeleteAccessPointInput{AccessPointId: ap.AccessPointId})
	require.NoError(t, err)

	_, err = client.DeleteMountTarget(ctx, &s3filessdk.DeleteMountTargetInput{MountTargetId: mt.MountTargetId})
	require.NoError(t, err)

	_, err = client.DeleteFileSystem(
		ctx,
		&s3filessdk.DeleteFileSystemInput{FileSystemId: fsID, ForceDelete: aws.Bool(true)},
	)
	require.NoError(t, err)

	_, err = client.GetFileSystem(ctx, &s3filessdk.GetFileSystemInput{FileSystemId: fsID})
	assert.Equal(t, "ResourceNotFoundException", awsErrorCode(err))
}
