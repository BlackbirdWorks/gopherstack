package rds_test

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	rdssdk "github.com/aws/aws-sdk-go-v2/service/rds"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAccountScopeHidesOtherAccountsGroups(t *testing.T) {
	t.Parallel()

	tests := []struct {
		describe func(ctx context.Context, c *rdssdk.Client) (int, error)
		remove   func(ctx context.Context, c *rdssdk.Client) error
		name     string
		wantCode string
	}{
		{
			name: "parameter group", wantCode: "DBParameterGroupNotFound",
			describe: func(ctx context.Context, c *rdssdk.Client) (int, error) {
				out, err := c.DescribeDBParameterGroups(ctx, &rdssdk.DescribeDBParameterGroupsInput{})
				if err != nil {
					return 0, err
				}

				return len(out.DBParameterGroups), nil
			},
			remove: func(ctx context.Context, c *rdssdk.Client) error {
				_, err := c.DeleteDBParameterGroup(ctx, &rdssdk.DeleteDBParameterGroupInput{
					DBParameterGroupName: aws.String("scope-pg"),
				})

				return err
			},
		},
		{
			name: "cluster parameter group", wantCode: "DBParameterGroupNotFound",
			describe: func(ctx context.Context, c *rdssdk.Client) (int, error) {
				out, err := c.DescribeDBClusterParameterGroups(ctx, &rdssdk.DescribeDBClusterParameterGroupsInput{})
				if err != nil {
					return 0, err
				}

				return len(out.DBClusterParameterGroups), nil
			},
			remove: func(ctx context.Context, c *rdssdk.Client) error {
				_, err := c.DeleteDBClusterParameterGroup(ctx, &rdssdk.DeleteDBClusterParameterGroupInput{
					DBClusterParameterGroupName: aws.String("scope-cpg"),
				})

				return err
			},
		},
		{
			name: "subnet group", wantCode: "DBSubnetGroupNotFoundFault",
			describe: func(ctx context.Context, c *rdssdk.Client) (int, error) {
				out, err := c.DescribeDBSubnetGroups(ctx, &rdssdk.DescribeDBSubnetGroupsInput{})
				if err != nil {
					return 0, err
				}

				return len(out.DBSubnetGroups), nil
			},
			remove: func(ctx context.Context, c *rdssdk.Client) error {
				_, err := c.DeleteDBSubnetGroup(ctx, &rdssdk.DeleteDBSubnetGroupInput{
					DBSubnetGroupName: aws.String("scope-sng"),
				})

				return err
			},
		},
		{
			name: "option group", wantCode: "OptionGroupNotFoundFault",
			describe: func(ctx context.Context, c *rdssdk.Client) (int, error) {
				out, err := c.DescribeOptionGroups(ctx, &rdssdk.DescribeOptionGroupsInput{})
				if err != nil {
					return 0, err
				}

				return len(out.OptionGroupsList), nil
			},
			remove: func(ctx context.Context, c *rdssdk.Client) error {
				_, err := c.DeleteOptionGroup(ctx, &rdssdk.DeleteOptionGroupInput{
					OptionGroupName: aws.String("scope-og"),
				})

				return err
			},
		},
		{
			name: "event subscription", wantCode: "SubscriptionNotFound",
			describe: func(ctx context.Context, c *rdssdk.Client) (int, error) {
				out, err := c.DescribeEventSubscriptions(ctx, &rdssdk.DescribeEventSubscriptionsInput{})
				if err != nil {
					return 0, err
				}

				return len(out.EventSubscriptionsList), nil
			},
			remove: func(ctx context.Context, c *rdssdk.Client) error {
				_, err := c.DeleteEventSubscription(ctx, &rdssdk.DeleteEventSubscriptionInput{
					SubscriptionName: aws.String("scope-sub"),
				})

				return err
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			s := newShareStack(t)
			ctx := t.Context()
			owner, guest := s.clients[shareOwner], s.clients[shareGuest]

			seedGroups(t, owner)

			n, err := tt.describe(ctx, owner)
			require.NoError(t, err)
			assert.Equal(t, 1, n, "the owner sees its own group")

			n, err = tt.describe(ctx, guest)
			require.NoError(t, err)
			assert.Zero(t, n, "another account's group is not listed")

			assert.Equal(t, tt.wantCode, errCode(tt.remove(ctx, guest)))
			require.NoError(t, tt.remove(ctx, owner))
		})
	}
}

func seedGroups(t *testing.T, owner *rdssdk.Client) {
	t.Helper()

	ctx := t.Context()

	_, err := owner.CreateDBParameterGroup(ctx, &rdssdk.CreateDBParameterGroupInput{
		DBParameterGroupName: aws.String("scope-pg"), DBParameterGroupFamily: aws.String("postgres16"),
		Description: aws.String("d"),
	})
	require.NoError(t, err)

	_, err = owner.CreateDBClusterParameterGroup(ctx, &rdssdk.CreateDBClusterParameterGroupInput{
		DBClusterParameterGroupName: aws.String("scope-cpg"), DBParameterGroupFamily: aws.String("aurora-postgresql16"),
		Description: aws.String("d"),
	})
	require.NoError(t, err)

	_, err = owner.CreateDBSubnetGroup(ctx, &rdssdk.CreateDBSubnetGroupInput{
		DBSubnetGroupName: aws.String("scope-sng"), DBSubnetGroupDescription: aws.String("d"),
		SubnetIds: []string{"subnet-a", "subnet-b"},
	})
	require.NoError(t, err)

	_, err = owner.CreateOptionGroup(ctx, &rdssdk.CreateOptionGroupInput{
		OptionGroupName: aws.String("scope-og"), EngineName: aws.String("mysql"),
		MajorEngineVersion: aws.String("8.0"), OptionGroupDescription: aws.String("d"),
	})
	require.NoError(t, err)

	_, err = owner.CreateEventSubscription(ctx, &rdssdk.CreateEventSubscriptionInput{
		SubscriptionName: aws.String("scope-sub"), SnsTopicArn: aws.String("arn:aws:sns:us-east-1:000000000000:t"),
	})
	require.NoError(t, err)
}
