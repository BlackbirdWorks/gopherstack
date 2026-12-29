package integration_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	rdssdk "github.com/aws/aws-sdk-go-v2/service/rds"
	smithy "github.com/aws/smithy-go"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func createRDSClientForAccount(t *testing.T, account string) *rdssdk.Client {
	t.Helper()

	cfg, err := config.LoadDefaultConfig(
		t.Context(),
		config.WithRegion("us-east-1"),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(account, "test", "")),
	)
	require.NoError(t, err)

	return rdssdk.NewFromConfig(cfg, func(o *rdssdk.Options) { o.BaseEndpoint = aws.String(endpoint) })
}

func TestIntegration_RDS_SnapshotSharingAcrossAccounts(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	const (
		owner = "444444444444"
		guest = "555555555555"
		other = "666666666666"
	)

	ownerC, guestC, otherC := createRDSClientForAccount(t, owner), createRDSClientForAccount(t, guest),
		createRDSClientForAccount(t, other)
	ctx := t.Context()
	suffix := uuid.NewString()[:8]
	src, snap, restored := "share-src-"+suffix, "share-snap-"+suffix, "share-guest-"+suffix
	snapARN := "arn:aws:rds:us-east-1:" + owner + ":snapshot:" + snap

	_, err := ownerC.CreateDBInstance(ctx, &rdssdk.CreateDBInstanceInput{
		DBInstanceIdentifier: aws.String(src), Engine: aws.String("postgres"),
		DBInstanceClass: aws.String("db.t3.micro"), MasterUsername: aws.String("admin"),
		MasterUserPassword: aws.String("Passw0rd!x"), AllocatedStorage: aws.Int32(20),
	})
	require.NoError(t, err)

	_, err = ownerC.CreateDBSnapshot(ctx, &rdssdk.CreateDBSnapshotInput{
		DBInstanceIdentifier: aws.String(src), DBSnapshotIdentifier: aws.String(snap),
	})
	require.NoError(t, err)

	_, err = ownerC.ModifyDBSnapshotAttribute(ctx, &rdssdk.ModifyDBSnapshotAttributeInput{
		DBSnapshotIdentifier: aws.String(snap), AttributeName: aws.String("restore"), ValuesToAdd: []string{guest},
	})
	require.NoError(t, err)

	shared, err := guestC.DescribeDBSnapshots(ctx, &rdssdk.DescribeDBSnapshotsInput{
		IncludeShared: aws.Bool(true), SnapshotType: aws.String("shared"),
	})
	require.NoError(t, err)

	seen := make([]string, 0, len(shared.DBSnapshots))
	for _, s := range shared.DBSnapshots {
		seen = append(seen, aws.ToString(s.DBSnapshotIdentifier))
	}

	assert.Contains(t, seen, snap)

	_, err = otherC.RestoreDBInstanceFromDBSnapshot(ctx, &rdssdk.RestoreDBInstanceFromDBSnapshotInput{
		DBInstanceIdentifier: aws.String("share-other-" + suffix), DBSnapshotIdentifier: aws.String(snapARN),
	})
	require.Error(t, err)

	var apiErr smithy.APIError

	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, "DBSnapshotNotFound", apiErr.ErrorCode())

	_, err = guestC.RestoreDBInstanceFromDBSnapshot(ctx, &rdssdk.RestoreDBInstanceFromDBSnapshotInput{
		DBInstanceIdentifier: aws.String(restored), DBSnapshotIdentifier: aws.String(snapARN),
	})
	require.NoError(t, err)

	_, err = ownerC.DescribeDBInstances(
		ctx,
		&rdssdk.DescribeDBInstancesInput{DBInstanceIdentifier: aws.String(restored)},
	)
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, "DBInstanceNotFound", apiErr.ErrorCode())

	_, err = guestC.ModifyDBInstance(ctx, &rdssdk.ModifyDBInstanceInput{
		DBInstanceIdentifier: aws.String(src), ApplyImmediately: aws.Bool(true),
	})
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, "DBInstanceNotFound", apiErr.ErrorCode())

	got, err := guestC.DescribeDBInstances(
		ctx,
		&rdssdk.DescribeDBInstancesInput{DBInstanceIdentifier: aws.String(restored)},
	)
	require.NoError(t, err)
	require.Len(t, got.DBInstances, 1)
}
