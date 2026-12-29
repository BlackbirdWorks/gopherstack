package rds_test

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	rdssdk "github.com/aws/aws-sdk-go-v2/service/rds"
	rdstypes "github.com/aws/aws-sdk-go-v2/service/rds/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/config"
	"github.com/blackbirdworks/gopherstack/services/rds"
)

func (s *shareStack) seedOwnerResources(t *testing.T) (string, string) {
	t.Helper()

	owner := s.clients[shareOwner]

	inst, err := owner.CreateDBInstance(t.Context(), &rdssdk.CreateDBInstanceInput{
		DBInstanceIdentifier: aws.String("scope-inst"), Engine: aws.String("postgres"),
		DBInstanceClass: aws.String("db.t3.micro"), MasterUsername: aws.String("admin"),
		MasterUserPassword: aws.String("Passw0rd!x"), AllocatedStorage: aws.Int32(20),
	})
	require.NoError(t, err)

	cl, err := owner.CreateDBCluster(t.Context(), &rdssdk.CreateDBClusterInput{
		DBClusterIdentifier: aws.String("scope-cluster"), Engine: aws.String("aurora-postgresql"),
		MasterUsername: aws.String("admin"), MasterUserPassword: aws.String("Passw0rd!x"),
	})
	require.NoError(t, err)

	return aws.ToString(inst.DBInstance.DBInstanceArn), aws.ToString(cl.DBCluster.DBClusterArn)
}

func errCode(err error) string {
	if apiErr, ok := errors.AsType[smithy.APIError](err); ok {
		return apiErr.ErrorCode()
	}

	return ""
}

func TestAccountScopeHidesOtherAccountsResources(t *testing.T) {
	t.Parallel()

	tests := []struct {
		call     func(ctx context.Context, c *rdssdk.Client, instARN, clusterARN string) error
		name     string
		wantCode string
	}{
		{
			name: "read replica from source id", wantCode: "DBInstanceNotFound",
			call: func(ctx context.Context, c *rdssdk.Client, _, _ string) error {
				_, err := c.CreateDBInstanceReadReplica(ctx, &rdssdk.CreateDBInstanceReadReplicaInput{
					DBInstanceIdentifier: aws.String("g-replica"), SourceDBInstanceIdentifier: aws.String("scope-inst"),
				})

				return err
			},
		},
		{
			name: "read replica from source arn", wantCode: "DBInstanceNotFound",
			call: func(ctx context.Context, c *rdssdk.Client, instARN, _ string) error {
				_, err := c.CreateDBInstanceReadReplica(ctx, &rdssdk.CreateDBInstanceReadReplicaInput{
					DBInstanceIdentifier: aws.String("g-replica"), SourceDBInstanceIdentifier: aws.String(instARN),
				})

				return err
			},
		},
		{
			name: "instance point in time", wantCode: "DBInstanceNotFound",
			call: func(ctx context.Context, c *rdssdk.Client, _, _ string) error {
				_, err := c.RestoreDBInstanceToPointInTime(ctx, &rdssdk.RestoreDBInstanceToPointInTimeInput{
					TargetDBInstanceIdentifier: aws.String("g-pitr"),
					SourceDBInstanceIdentifier: aws.String("scope-inst"),
					UseLatestRestorableTime:    aws.Bool(true),
				})

				return err
			},
		},
		{
			name: "cluster point in time", wantCode: "DBClusterNotFoundFault",
			call: func(ctx context.Context, c *rdssdk.Client, _, _ string) error {
				_, err := c.RestoreDBClusterToPointInTime(ctx, &rdssdk.RestoreDBClusterToPointInTimeInput{
					DBClusterIdentifier:       aws.String("g-cluster-pitr"),
					SourceDBClusterIdentifier: aws.String("scope-cluster"),
					UseLatestRestorableTime:   aws.Bool(true),
				})

				return err
			},
		},
		{
			name: "replica cluster source slash form", wantCode: "DBClusterNotFoundFault",
			call: func(ctx context.Context, c *rdssdk.Client, _, _ string) error {
				_, err := c.CreateDBInstanceReadReplica(ctx, &rdssdk.CreateDBInstanceReadReplicaInput{
					DBInstanceIdentifier:      aws.String("g-replica-slash"),
					SourceDBClusterIdentifier: aws.String(":cluster/scope-cluster"),
				})

				return err
			},
		},
		{
			name: "delete instance", wantCode: "DBInstanceNotFound",
			call: func(ctx context.Context, c *rdssdk.Client, _, _ string) error {
				_, err := c.DeleteDBInstance(ctx, &rdssdk.DeleteDBInstanceInput{
					DBInstanceIdentifier: aws.String("scope-inst"), SkipFinalSnapshot: aws.Bool(true),
				})

				return err
			},
		},
		{
			name: "modify instance", wantCode: "DBInstanceNotFound",
			call: func(ctx context.Context, c *rdssdk.Client, _, _ string) error {
				_, err := c.ModifyDBInstance(ctx, &rdssdk.ModifyDBInstanceInput{
					DBInstanceIdentifier: aws.String("scope-inst"), ApplyImmediately: aws.Bool(true),
				})

				return err
			},
		},
		{
			name: "reboot instance", wantCode: "DBInstanceNotFound",
			call: func(ctx context.Context, c *rdssdk.Client, _, _ string) error {
				_, err := c.RebootDBInstance(
					ctx,
					&rdssdk.RebootDBInstanceInput{DBInstanceIdentifier: aws.String("scope-inst")},
				)

				return err
			},
		},
		{
			name: "stop instance", wantCode: "DBInstanceNotFound",
			call: func(ctx context.Context, c *rdssdk.Client, _, _ string) error {
				_, err := c.StopDBInstance(
					ctx,
					&rdssdk.StopDBInstanceInput{DBInstanceIdentifier: aws.String("scope-inst")},
				)

				return err
			},
		},
		{
			name: "start instance", wantCode: "DBInstanceNotFound",
			call: func(ctx context.Context, c *rdssdk.Client, _, _ string) error {
				_, err := c.StartDBInstance(
					ctx,
					&rdssdk.StartDBInstanceInput{DBInstanceIdentifier: aws.String("scope-inst")},
				)

				return err
			},
		},
		{
			name: "promote replica", wantCode: "DBInstanceNotFound",
			call: func(ctx context.Context, c *rdssdk.Client, _, _ string) error {
				_, err := c.PromoteReadReplica(
					ctx,
					&rdssdk.PromoteReadReplicaInput{DBInstanceIdentifier: aws.String("scope-inst")},
				)

				return err
			},
		},
		{
			name: "delete cluster", wantCode: "DBClusterNotFoundFault",
			call: func(ctx context.Context, c *rdssdk.Client, _, _ string) error {
				_, err := c.DeleteDBCluster(ctx, &rdssdk.DeleteDBClusterInput{
					DBClusterIdentifier: aws.String("scope-cluster"), SkipFinalSnapshot: aws.Bool(true),
				})

				return err
			},
		},
		{
			name: "modify cluster", wantCode: "DBClusterNotFoundFault",
			call: func(ctx context.Context, c *rdssdk.Client, _, _ string) error {
				_, err := c.ModifyDBCluster(ctx, &rdssdk.ModifyDBClusterInput{
					DBClusterIdentifier: aws.String("scope-cluster"), ApplyImmediately: aws.Bool(true),
				})

				return err
			},
		},
		{
			name: "failover cluster", wantCode: "DBClusterNotFoundFault",
			call: func(ctx context.Context, c *rdssdk.Client, _, _ string) error {
				_, err := c.FailoverDBCluster(
					ctx,
					&rdssdk.FailoverDBClusterInput{DBClusterIdentifier: aws.String("scope-cluster")},
				)

				return err
			},
		},
		{
			name: "stop cluster", wantCode: "DBClusterNotFoundFault",
			call: func(ctx context.Context, c *rdssdk.Client, _, _ string) error {
				_, err := c.StopDBCluster(
					ctx,
					&rdssdk.StopDBClusterInput{DBClusterIdentifier: aws.String("scope-cluster")},
				)

				return err
			},
		},
		{
			name: "start cluster", wantCode: "DBClusterNotFoundFault",
			call: func(ctx context.Context, c *rdssdk.Client, _, _ string) error {
				_, err := c.StartDBCluster(
					ctx,
					&rdssdk.StartDBClusterInput{DBClusterIdentifier: aws.String("scope-cluster")},
				)

				return err
			},
		},
		{
			name: "cluster replication source arn", wantCode: "DBClusterNotFoundFault",
			call: func(ctx context.Context, c *rdssdk.Client, _, clusterARN string) error {
				_, err := c.CreateDBCluster(ctx, &rdssdk.CreateDBClusterInput{
					DBClusterIdentifier: aws.String("g-repl-cluster"), Engine: aws.String("aurora-postgresql"),
					ReplicationSourceIdentifier: aws.String(clusterARN),
				})

				return err
			},
		},
		{
			name: "disable http endpoint by arn", wantCode: "DBClusterNotFoundFault",
			call: func(ctx context.Context, c *rdssdk.Client, _, clusterARN string) error {
				in := &rdssdk.DisableHttpEndpointInput{ResourceArn: aws.String(clusterARN)}
				_, err := c.DisableHttpEndpoint(ctx, in)

				return err
			},
		},
		{
			name: "enable http endpoint by arn", wantCode: "DBClusterNotFoundFault",
			call: func(ctx context.Context, c *rdssdk.Client, _, clusterARN string) error {
				in := &rdssdk.EnableHttpEndpointInput{ResourceArn: aws.String(clusterARN)}
				_, err := c.EnableHttpEndpoint(ctx, in)

				return err
			},
		},
		{
			name: "add tags by arn", wantCode: "DBInstanceNotFound",
			call: func(ctx context.Context, c *rdssdk.Client, instARN, _ string) error {
				_, err := c.AddTagsToResource(ctx, &rdssdk.AddTagsToResourceInput{
					ResourceName: aws.String(instARN),
					Tags:         []rdstypes.Tag{{Key: aws.String("k"), Value: aws.String("v")}},
				})

				return err
			},
		},
		{
			name: "remove tags by arn", wantCode: "DBClusterNotFoundFault",
			call: func(ctx context.Context, c *rdssdk.Client, _, clusterARN string) error {
				_, err := c.RemoveTagsFromResource(ctx, &rdssdk.RemoveTagsFromResourceInput{
					ResourceName: aws.String(clusterARN), TagKeys: []string{"k"},
				})

				return err
			},
		},
		{
			name: "list tags by arn", wantCode: "DBInstanceNotFound",
			call: func(ctx context.Context, c *rdssdk.Client, instARN, _ string) error {
				in := &rdssdk.ListTagsForResourceInput{ResourceName: aws.String(instARN)}
				_, err := c.ListTagsForResource(ctx, in)

				return err
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			s := newShareStack(t)
			instARN, clusterARN := s.seedOwnerResources(t)

			err := tt.call(t.Context(), s.clients[shareGuest], instARN, clusterARN)
			require.Error(t, err)
			assert.Equal(t, tt.wantCode, errCode(err))
		})
	}
}

func TestAccountScopeOwnerStillAddressesOwnResources(t *testing.T) {
	t.Parallel()

	s := newShareStack(t)
	instARN, clusterARN := s.seedOwnerResources(t)
	owner := s.clients[shareOwner]

	_, err := owner.AddTagsToResource(t.Context(), &rdssdk.AddTagsToResourceInput{
		ResourceName: aws.String(instARN), Tags: []rdstypes.Tag{{Key: aws.String("k"), Value: aws.String("v")}},
	})
	require.NoError(t, err)

	_, err = owner.EnableHttpEndpoint(t.Context(), &rdssdk.EnableHttpEndpointInput{ResourceArn: aws.String(clusterARN)})
	require.NoError(t, err)

	_, err = owner.CreateDBInstanceReadReplica(t.Context(), &rdssdk.CreateDBInstanceReadReplicaInput{
		DBInstanceIdentifier: aws.String("own-replica"), SourceDBInstanceIdentifier: aws.String("scope-inst"),
	})
	require.NoError(t, err)

	_, err = s.clients[shareGuest].DescribeDBInstances(t.Context(), &rdssdk.DescribeDBInstancesInput{
		DBInstanceIdentifier: aws.String("own-replica"),
	})
	require.Error(t, err)
	assert.Equal(t, "DBInstanceNotFound", errCode(err))
}

func TestSharedSnapshotTagging(t *testing.T) {
	t.Parallel()

	s := newShareStack(t)
	s.seedSnapshots(t)

	arn := snapshotARN(shareOwner, "snap-shared")
	guest := s.clients[shareGuest]

	_, err := guest.ListTagsForResource(t.Context(), &rdssdk.ListTagsForResourceInput{ResourceName: aws.String(arn)})
	require.NoError(t, err)

	_, err = guest.AddTagsToResource(t.Context(), &rdssdk.AddTagsToResourceInput{
		ResourceName: aws.String(arn), Tags: []rdstypes.Tag{{Key: aws.String("k"), Value: aws.String("v")}},
	})
	require.Error(t, err)
	assert.Equal(t, "DBSnapshotNotFound", errCode(err))

	_, err = s.clients[shareOther].ListTagsForResource(t.Context(), &rdssdk.ListTagsForResourceInput{
		ResourceName: aws.String(snapshotARN(shareOwner, "snap-private")),
	})
	require.Error(t, err)
	assert.Equal(t, "DBSnapshotNotFound", errCode(err))
}

func TestCreateRecordsOwnerBeforeInsertIsVisible(t *testing.T) {
	t.Parallel()

	b := rds.NewInMemoryBackend("000000000000", config.DefaultRegion)
	t.Cleanup(b.Close)

	inst, err := b.CreateDBInstance("owned", "postgres", "db.t3.micro", "", "admin", "", 20,
		rds.DBInstanceOptions{CallerAccount: shareOwner, MasterUserPassword: "Passw0rd!x"})
	require.NoError(t, err)
	assert.Equal(t, shareOwner, inst.OwnerAccountID)

	cl, err := b.CreateDBCluster("owned-cl", "aurora-postgresql", "admin", "", "", 0, nil,
		rds.DBClusterOptions{CallerAccount: shareOwner, MasterUserPassword: "Passw0rd!x"})
	require.NoError(t, err)
	assert.Equal(t, shareOwner, cl.OwnerAccountID)
}
