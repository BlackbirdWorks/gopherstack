package rds_test

import (
	"context"
	"slices"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	rdssdk "github.com/aws/aws-sdk-go-v2/service/rds"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/rds"
)

type scopedResource struct {
	create   func(t *testing.T, s *shareStack, c *rdssdk.Client) error
	count    func(ctx context.Context, c *rdssdk.Client) (int, error)
	remove   func(ctx context.Context, c, _ *rdssdk.Client) error
	name     string
	wantCode string
}

const (
	scopeRoleARN   = "arn:aws:iam::000000000000:role/scope-role"
	scopeSourceARN = "arn:aws:rds:us-east-1:000000000000:cluster:scope-src"
)

func scopedResourceCases() []scopedResource {
	return slices.Concat(
		scopedGlobalResourceCases(),
		scopedProxyResourceCases(),
		scopedGroupResourceCases(),
		scopedEngineResourceCases(),
	)
}

func scopedGlobalResourceCases() []scopedResource {
	return []scopedResource{
		{
			name: "global cluster", wantCode: "GlobalClusterNotFoundFault",
			create: func(t *testing.T, _ *shareStack, c *rdssdk.Client) error {
				t.Helper()

				ctx := t.Context()

				_, err := c.CreateGlobalCluster(ctx, &rdssdk.CreateGlobalClusterInput{
					GlobalClusterIdentifier: aws.String("scope-global"), Engine: aws.String("aurora-postgresql"),
				})

				return err
			},
			count: func(ctx context.Context, c *rdssdk.Client) (int, error) {
				out, err := c.DescribeGlobalClusters(ctx, &rdssdk.DescribeGlobalClustersInput{})
				if err != nil {
					return 0, err
				}

				return len(out.GlobalClusters), nil
			},
			remove: func(ctx context.Context, c, _ *rdssdk.Client) error {
				_, err := c.DeleteGlobalCluster(ctx, &rdssdk.DeleteGlobalClusterInput{
					GlobalClusterIdentifier: aws.String("scope-global"),
				})

				return err
			},
		},
		{
			name: "db security group", wantCode: "DBSecurityGroupNotFound",
			create: func(t *testing.T, _ *shareStack, c *rdssdk.Client) error {
				t.Helper()

				ctx := t.Context()

				_, err := c.CreateDBSecurityGroup(ctx, &rdssdk.CreateDBSecurityGroupInput{
					DBSecurityGroupName: aws.String("scope-secgrp"), DBSecurityGroupDescription: aws.String("d"),
				})

				return err
			},
			count: func(ctx context.Context, c *rdssdk.Client) (int, error) {
				out, err := c.DescribeDBSecurityGroups(ctx, &rdssdk.DescribeDBSecurityGroupsInput{})
				if err != nil {
					return 0, err
				}

				return len(out.DBSecurityGroups), nil
			},
			remove: func(ctx context.Context, c, _ *rdssdk.Client) error {
				_, err := c.DeleteDBSecurityGroup(ctx, &rdssdk.DeleteDBSecurityGroupInput{
					DBSecurityGroupName: aws.String("scope-secgrp"),
				})

				return err
			},
		},
		{
			name: "integration", wantCode: "IntegrationNotFoundFault",
			create: func(t *testing.T, _ *shareStack, c *rdssdk.Client) error {
				t.Helper()

				ctx := t.Context()

				_, err := c.CreateIntegration(ctx, &rdssdk.CreateIntegrationInput{
					IntegrationName: aws.String("scope-etl"), SourceArn: aws.String(scopeSourceARN),
					TargetArn: aws.String("arn:aws:redshift-serverless:us-east-1:000000000000:namespace/ns"),
				})

				return err
			},
			count: func(ctx context.Context, c *rdssdk.Client) (int, error) {
				out, err := c.DescribeIntegrations(ctx, &rdssdk.DescribeIntegrationsInput{})
				if err != nil {
					return 0, err
				}

				return len(out.Integrations), nil
			},
			remove: func(ctx context.Context, c, _ *rdssdk.Client) error {
				_, err := c.DeleteIntegration(ctx, &rdssdk.DeleteIntegrationInput{
					IntegrationIdentifier: aws.String("scope-etl"),
				})

				return err
			},
		},
		{
			name: "export task", wantCode: "ExportTaskNotFound",
			create: func(t *testing.T, _ *shareStack, c *rdssdk.Client) error {
				t.Helper()

				ctx := t.Context()

				_, err := c.StartExportTask(ctx, &rdssdk.StartExportTaskInput{
					ExportTaskIdentifier: aws.String("scope-export"), SourceArn: aws.String(scopeSourceARN),
					S3BucketName: aws.String("scope-bucket"), IamRoleArn: aws.String(scopeRoleARN),
					KmsKeyId: aws.String("scope-key"),
				})

				return err
			},
			count: func(ctx context.Context, c *rdssdk.Client) (int, error) {
				out, err := c.DescribeExportTasks(ctx, &rdssdk.DescribeExportTasksInput{})
				if err != nil {
					return 0, err
				}

				return len(out.ExportTasks), nil
			},
			remove: func(ctx context.Context, c, _ *rdssdk.Client) error {
				_, err := c.CancelExportTask(ctx, &rdssdk.CancelExportTaskInput{
					ExportTaskIdentifier: aws.String("scope-export"),
				})

				return err
			},
		},
	}
}

func scopedProxyResourceCases() []scopedResource {
	return []scopedResource{
		{
			name: "db proxy", wantCode: "DBProxyNotFoundFault",
			create: func(t *testing.T, _ *shareStack, c *rdssdk.Client) error {
				t.Helper()

				ctx := t.Context()

				return createScopeProxy(ctx, c, scopeRoleARN)
			},
			count: func(ctx context.Context, c *rdssdk.Client) (int, error) {
				out, err := c.DescribeDBProxies(ctx, &rdssdk.DescribeDBProxiesInput{})
				if err != nil {
					return 0, err
				}

				return len(out.DBProxies), nil
			},
			remove: func(ctx context.Context, c, _ *rdssdk.Client) error {
				_, err := c.DeleteDBProxy(ctx, &rdssdk.DeleteDBProxyInput{DBProxyName: aws.String("scope-proxy")})

				return err
			},
		},
		{
			name: "db proxy endpoint", wantCode: "DBProxyEndpointNotFoundFault",
			create: func(t *testing.T, _ *shareStack, c *rdssdk.Client) error {
				t.Helper()

				ctx := t.Context()

				if err := createScopeProxy(ctx, c, scopeRoleARN); err != nil {
					return err
				}

				_, err := c.CreateDBProxyEndpoint(ctx, &rdssdk.CreateDBProxyEndpointInput{
					DBProxyEndpointName: aws.String("scope-proxy-ep"), DBProxyName: aws.String("scope-proxy"),
					VpcSubnetIds: []string{"subnet-1"},
				})

				return err
			},
			count: func(ctx context.Context, c *rdssdk.Client) (int, error) {
				out, err := c.DescribeDBProxyEndpoints(ctx, &rdssdk.DescribeDBProxyEndpointsInput{})
				if err != nil {
					return 0, err
				}

				return len(out.DBProxyEndpoints), nil
			},
			remove: func(ctx context.Context, c, _ *rdssdk.Client) error {
				_, err := c.DeleteDBProxyEndpoint(ctx, &rdssdk.DeleteDBProxyEndpointInput{
					DBProxyEndpointName: aws.String("scope-proxy-ep"),
				})

				return err
			},
		},
		{
			name: "db cluster group", wantCode: "DBClusterGroupNotFound",
			create: func(t *testing.T, _ *shareStack, c *rdssdk.Client) error {
				t.Helper()

				ctx := t.Context()

				_, err := c.CreateDBClusterGroup(ctx, &rdssdk.CreateDBClusterGroupInput{
					DBClusterGroupIdentifier: aws.String("scope-cgroup"), Engine: aws.String("aurora-postgresql"),
				})

				return err
			},
			count: func(ctx context.Context, c *rdssdk.Client) (int, error) {
				out, err := c.DescribeDBClusterGroups(ctx, &rdssdk.DescribeDBClusterGroupsInput{})
				if err != nil {
					return 0, err
				}

				return len(out.DBClusterGroups), nil
			},
			remove: func(ctx context.Context, c, _ *rdssdk.Client) error {
				_, err := c.DeleteDBClusterGroup(ctx, &rdssdk.DeleteDBClusterGroupInput{
					DBClusterGroupIdentifier: aws.String("scope-cgroup"),
				})

				return err
			},
		},
		{
			name: "db cluster group snapshot", wantCode: "DBClusterGroupSnapshotNotFound",
			create: func(t *testing.T, _ *shareStack, c *rdssdk.Client) error {
				t.Helper()

				ctx := t.Context()

				_, err := c.CreateDBClusterGroup(ctx, &rdssdk.CreateDBClusterGroupInput{
					DBClusterGroupIdentifier: aws.String("scope-cgroup"), Engine: aws.String("aurora-postgresql"),
				})
				if err != nil {
					return err
				}

				_, err = c.CreateDBClusterGroupSnapshot(ctx, &rdssdk.CreateDBClusterGroupSnapshotInput{
					DBClusterGroupIdentifier:         aws.String("scope-cgroup"),
					DBClusterGroupSnapshotIdentifier: aws.String("scope-cgroup-snap"),
				})

				return err
			},
			count: func(ctx context.Context, c *rdssdk.Client) (int, error) {
				out, err := c.DescribeDBClusterGroupSnapshots(ctx, &rdssdk.DescribeDBClusterGroupSnapshotsInput{})
				if err != nil {
					return 0, err
				}

				return len(out.DBClusterGroupSnapshots), nil
			},
			remove: func(ctx context.Context, c, _ *rdssdk.Client) error {
				_, err := c.DeleteDBClusterGroupSnapshot(ctx, &rdssdk.DeleteDBClusterGroupSnapshotInput{
					DBClusterGroupSnapshotIdentifier: aws.String("scope-cgroup-snap"),
				})

				return err
			},
		},
	}
}

func scopedGroupResourceCases() []scopedResource {
	return []scopedResource{
		{
			name: "db capacity reservation", wantCode: "DBCapacityReservationNotFound",
			create: func(t *testing.T, _ *shareStack, c *rdssdk.Client) error {
				t.Helper()

				ctx := t.Context()

				_, err := c.CreateDBCapacityReservation(ctx, &rdssdk.CreateDBCapacityReservationInput{
					DBCapacityReservationName: aws.String("scope-res"), DBInstanceClass: aws.String("db.r6g.large"),
					Engine: aws.String("postgres"), AvailabilityZones: []string{"us-east-1a"},
					CapacityPerAvailabilityZone: aws.Int32(1),
				})

				return err
			},
			count: func(ctx context.Context, c *rdssdk.Client) (int, error) {
				out, err := c.DescribeDBCapacityReservations(ctx, &rdssdk.DescribeDBCapacityReservationsInput{})
				if err != nil {
					return 0, err
				}

				return len(out.DBCapacityReservations), nil
			},
			remove: func(ctx context.Context, c, _ *rdssdk.Client) error {
				_, err := c.CancelDBCapacityReservation(ctx, &rdssdk.CancelDBCapacityReservationInput{
					DBCapacityReservationIdentifier: aws.String("scope-res"),
				})

				return err
			},
		},

		{
			name: "custom engine version", wantCode: "CustomDBEngineVersionNotFoundFault",
			create: func(t *testing.T, _ *shareStack, c *rdssdk.Client) error {
				t.Helper()

				_, err := c.CreateCustomDBEngineVersion(t.Context(), &rdssdk.CreateCustomDBEngineVersionInput{
					Engine: aws.String("custom-oracle-ee"), EngineVersion: aws.String("19.scope"),
					DatabaseInstallationFilesS3BucketName: aws.String("scope-bucket"),
					KMSKeyId:                              aws.String("scope-key"),
				})

				return err
			},
			count: func(ctx context.Context, c *rdssdk.Client) (int, error) {
				out, err := c.DescribeDBEngineVersions(ctx, &rdssdk.DescribeDBEngineVersionsInput{
					Engine: aws.String("custom-oracle-ee"), EngineVersion: aws.String("19.scope"),
				})
				if err != nil {
					return 0, err
				}

				return len(out.DBEngineVersions), nil
			},
			remove: func(ctx context.Context, c, _ *rdssdk.Client) error {
				_, err := c.DeleteCustomDBEngineVersion(ctx, &rdssdk.DeleteCustomDBEngineVersionInput{
					Engine: aws.String("custom-oracle-ee"), EngineVersion: aws.String("19.scope"),
				})

				return err
			},
		},
		{
			name: "reserved db instance", wantCode: "",
			create: func(t *testing.T, _ *shareStack, c *rdssdk.Client) error {
				t.Helper()

				offers, err := c.DescribeReservedDBInstancesOfferings(
					t.Context(), &rdssdk.DescribeReservedDBInstancesOfferingsInput{})
				if err != nil || len(offers.ReservedDBInstancesOfferings) == 0 {
					return err
				}

				in := &rdssdk.PurchaseReservedDBInstancesOfferingInput{
					ReservedDBInstancesOfferingId: offers.ReservedDBInstancesOfferings[0].ReservedDBInstancesOfferingId,
					ReservedDBInstanceId:          aws.String("scope-reserved"),
				}
				_, err = c.PurchaseReservedDBInstancesOffering(t.Context(), in)

				return err
			},
			count: func(ctx context.Context, c *rdssdk.Client) (int, error) {
				out, err := c.DescribeReservedDBInstances(ctx, &rdssdk.DescribeReservedDBInstancesInput{})
				if err != nil {
					return 0, err
				}

				return len(out.ReservedDBInstances), nil
			},
			remove: func(ctx context.Context, c, _ *rdssdk.Client) error {
				_, err := c.DescribeReservedDBInstances(ctx, &rdssdk.DescribeReservedDBInstancesInput{
					ReservedDBInstanceId: aws.String("scope-reserved"),
				})

				return err
			},
		},
		{
			name: "db cluster endpoint", wantCode: "DBClusterEndpointNotFoundFault",
			create: func(t *testing.T, s *shareStack, c *rdssdk.Client) error {
				t.Helper()

				seedScopeCluster(t, s, c)

				_, err := c.CreateDBClusterEndpoint(t.Context(), &rdssdk.CreateDBClusterEndpointInput{
					DBClusterIdentifier: aws.String("scope-cl"), DBClusterEndpointIdentifier: aws.String("scope-cl-ep"),
					EndpointType: aws.String("READER"),
				})

				return err
			},
			count: func(ctx context.Context, c *rdssdk.Client) (int, error) {
				out, err := c.DescribeDBClusterEndpoints(ctx, &rdssdk.DescribeDBClusterEndpointsInput{})
				if err != nil {
					return 0, err
				}

				return len(out.DBClusterEndpoints), nil
			},
			remove: func(ctx context.Context, c, _ *rdssdk.Client) error {
				_, err := c.DeleteDBClusterEndpoint(ctx, &rdssdk.DeleteDBClusterEndpointInput{
					DBClusterEndpointIdentifier: aws.String("scope-cl-ep"),
				})

				return err
			},
		},
	}
}

func scopedEngineResourceCases() []scopedResource {
	return []scopedResource{
		{
			name: "branch", wantCode: "DBClusterNotFoundFault",
			create: func(t *testing.T, s *shareStack, c *rdssdk.Client) error {
				t.Helper()

				seedScopeCluster(t, s, c)

				_, err := c.CreateBranch(t.Context(), &rdssdk.CreateBranchInput{
					BranchName: aws.String("scope-branch"), SourceDBClusterIdentifier: aws.String("scope-cl"),
				})

				return err
			},
			count: func(ctx context.Context, c *rdssdk.Client) (int, error) {
				out, err := c.DescribeBranches(ctx, &rdssdk.DescribeBranchesInput{})
				if err != nil {
					return 0, err
				}

				return len(out.Branches), nil
			},
			remove: func(ctx context.Context, c, _ *rdssdk.Client) error {
				_, err := c.DeleteBranch(ctx, &rdssdk.DeleteBranchInput{
					BranchName: aws.String("scope-branch"), DBClusterIdentifier: aws.String("scope-cl"),
				})

				return err
			},
		},
		{
			name: "data group", wantCode: "DataGroupNotFoundFault",
			create: func(t *testing.T, s *shareStack, c *rdssdk.Client) error {
				t.Helper()

				seedScopeCluster(t, s, c)

				_, err := c.CreateDataGroup(t.Context(), &rdssdk.CreateDataGroupInput{
					DBClusterIdentifier: aws.String("scope-cl"), DataGroupName: aws.String("scopedg"),
				})

				return err
			},
			count: func(ctx context.Context, c *rdssdk.Client) (int, error) {
				out, err := c.DescribeDataGroups(ctx, &rdssdk.DescribeDataGroupsInput{})
				if err != nil {
					return 0, err
				}

				return len(out.DataGroups), nil
			},
			remove: func(ctx context.Context, c, owner *rdssdk.Client) error {
				out, err := owner.DescribeDataGroups(ctx, &rdssdk.DescribeDataGroupsInput{})
				if err != nil || len(out.DataGroups) == 0 {
					return err
				}

				_, err = c.DeleteDataGroup(ctx, &rdssdk.DeleteDataGroupInput{
					DataGroupIdentifier: out.DataGroups[0].DataGroupIdentifier,
				})

				return err
			},
		},
		{
			name: "db shard group", wantCode: "DBShardGroupNotFound",
			create: func(t *testing.T, s *shareStack, c *rdssdk.Client) error {
				t.Helper()

				seedScopeCluster(t, s, c)

				_, err := c.CreateDBShardGroup(t.Context(), &rdssdk.CreateDBShardGroupInput{
					DBShardGroupIdentifier: aws.String("scope-shard"), DBClusterIdentifier: aws.String("scope-cl"),
					MaxACU: aws.Float64(4),
				})

				return err
			},
			count: func(ctx context.Context, c *rdssdk.Client) (int, error) {
				out, err := c.DescribeDBShardGroups(ctx, &rdssdk.DescribeDBShardGroupsInput{})
				if err != nil {
					return 0, err
				}

				return len(out.DBShardGroups), nil
			},
			remove: func(ctx context.Context, c, _ *rdssdk.Client) error {
				_, err := c.DeleteDBShardGroup(ctx, &rdssdk.DeleteDBShardGroupInput{
					DBShardGroupIdentifier: aws.String("scope-shard"),
				})

				return err
			},
		},
		{
			name: "blue green deployment", wantCode: "BlueGreenDeploymentNotFoundFault",
			create: func(t *testing.T, s *shareStack, c *rdssdk.Client) error {
				t.Helper()

				seedScopeCluster(t, s, c)

				_, err := c.CreateBlueGreenDeployment(t.Context(), &rdssdk.CreateBlueGreenDeploymentInput{
					BlueGreenDeploymentName: aws.String("scope-bg"),
					Source:                  aws.String("arn:aws:rds:us-east-1:000000000000:cluster:scope-cl"),
				})

				return err
			},
			count: func(ctx context.Context, c *rdssdk.Client) (int, error) {
				out, err := c.DescribeBlueGreenDeployments(ctx, &rdssdk.DescribeBlueGreenDeploymentsInput{})
				if err != nil {
					return 0, err
				}

				return len(out.BlueGreenDeployments), nil
			},
			remove: func(ctx context.Context, c, owner *rdssdk.Client) error {
				out, err := owner.DescribeBlueGreenDeployments(ctx, &rdssdk.DescribeBlueGreenDeploymentsInput{})
				if err != nil || len(out.BlueGreenDeployments) == 0 {
					return err
				}

				_, err = c.DeleteBlueGreenDeployment(ctx, &rdssdk.DeleteBlueGreenDeploymentInput{
					BlueGreenDeploymentIdentifier: out.BlueGreenDeployments[0].BlueGreenDeploymentIdentifier,
				})

				return err
			},
		},
	}
}

func seedScopeCluster(t *testing.T, s *shareStack, c *rdssdk.Client) {
	t.Helper()

	_, err := c.CreateDBCluster(t.Context(), &rdssdk.CreateDBClusterInput{
		DBClusterIdentifier: aws.String("scope-cl"), Engine: aws.String("aurora-postgresql"),
		MasterUsername: aws.String("admin"), MasterUserPassword: aws.String("Passw0rd!x"),
	})
	require.NoError(t, err)
	rds.FlushClusterLifecycle(s.backend)
}

func createScopeProxy(ctx context.Context, c *rdssdk.Client, roleARN string) error {
	_, err := c.CreateDBProxy(ctx, &rdssdk.CreateDBProxyInput{
		DBProxyName: aws.String("scope-proxy"), EngineFamily: "MYSQL", RoleArn: aws.String(roleARN),
		VpcSubnetIds: []string{"subnet-1"},
	})

	return err
}

func TestAccountScopeHidesOtherAccountsResources_Standalone(t *testing.T) {
	t.Parallel()

	for _, tt := range scopedResourceCases() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			s := newShareStack(t)
			ctx := t.Context()
			owner, guest := s.clients[shareOwner], s.clients[shareGuest]

			require.NoError(t, tt.create(t, s, owner))

			n, err := tt.count(ctx, owner)
			require.NoError(t, err)
			assert.Equal(t, 1, n, "the owner sees its own resource")

			n, err = tt.count(ctx, guest)
			require.NoError(t, err)
			assert.Zero(t, n, "another account's resource is not listed")

			assert.Equal(t, tt.wantCode, errCode(tt.remove(ctx, guest, owner)))
			require.NoError(t, tt.remove(ctx, owner, owner))
		})
	}
}
