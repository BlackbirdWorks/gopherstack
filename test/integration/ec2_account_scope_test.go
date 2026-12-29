package integration_test

import (
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	ec2sdk "github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func createEC2ClientForAccount(t *testing.T, account string) *ec2sdk.Client {
	t.Helper()

	cfg, err := config.LoadDefaultConfig(
		t.Context(),
		config.WithRegion("us-east-1"),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(account, "secret", "")),
	)
	require.NoError(t, err)

	return ec2sdk.NewFromConfig(cfg, func(o *ec2sdk.Options) { o.BaseEndpoint = aws.String(endpoint) })
}

func TestIntegration_EC2_AccountScope(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	owner := createEC2ClientForAccount(t, randomAccountID())
	other := createEC2ClientForAccount(t, randomAccountID())
	ctx := t.Context()

	vpc, err := owner.CreateVpc(ctx, &ec2sdk.CreateVpcInput{CidrBlock: aws.String("10.77.0.0/16")})
	require.NoError(t, err)

	vpcID := aws.ToString(vpc.Vpc.VpcId)

	key, err := owner.CreateKeyPair(ctx, &ec2sdk.CreateKeyPairInput{KeyName: aws.String("scope-" + vpcID)})
	require.NoError(t, err)

	vol, err := owner.CreateVolume(ctx, &ec2sdk.CreateVolumeInput{
		AvailabilityZone: aws.String("us-east-1a"), Size: aws.Int32(1),
	})
	require.NoError(t, err)

	tgw, err := owner.CreateTransitGateway(ctx, &ec2sdk.CreateTransitGatewayInput{})
	require.NoError(t, err)

	pgName := "scope-" + vpcID
	_, err = owner.CreatePlacementGroup(ctx, &ec2sdk.CreatePlacementGroupInput{
		GroupName: aws.String(pgName), Strategy: ec2types.PlacementStrategyCluster,
	})
	require.NoError(t, err)

	tests := []struct {
		call func() error
		name string
		code string
	}{
		{name: "owner describes vpc", call: func() error {
			_, e := owner.DescribeVpcs(ctx, &ec2sdk.DescribeVpcsInput{VpcIds: []string{vpcID}})

			return e
		}},
		{name: "other deletes vpc", code: "InvalidVpcID.NotFound", call: func() error {
			_, e := other.DeleteVpc(ctx, &ec2sdk.DeleteVpcInput{VpcId: aws.String(vpcID)})

			return e
		}},
		{name: "other deletes key pair", code: "InvalidKeyPair.NotFound", call: func() error {
			_, e := other.DeleteKeyPair(ctx, &ec2sdk.DeleteKeyPairInput{KeyName: key.KeyName})

			return e
		}},
		{name: "other deletes transit gateway", code: "InvalidTransitGatewayID.NotFound", call: func() error {
			_, e := other.DeleteTransitGateway(ctx, &ec2sdk.DeleteTransitGatewayInput{
				TransitGatewayId: tgw.TransitGateway.TransitGatewayId,
			})

			return e
		}},
		{name: "other deletes placement group", code: "InvalidPlacementGroup.Unknown", call: func() error {
			_, e := other.DeletePlacementGroup(ctx, &ec2sdk.DeletePlacementGroupInput{GroupName: aws.String(pgName)})

			return e
		}},
		{name: "other deletes volume", code: "InvalidVolume.NotFound", call: func() error {
			_, e := other.DeleteVolume(ctx, &ec2sdk.DeleteVolumeInput{VolumeId: vol.VolumeId})

			return e
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			callErr := tt.call()
			if tt.code == "" {
				require.NoError(t, callErr)

				return
			}

			apiErr, ok := errorsAsAPI(callErr)
			require.True(t, ok, "%v", callErr)
			assert.Equal(t, tt.code, apiErr.ErrorCode())
		})
	}

	t.Run("other lists exclude owner resources", func(t *testing.T) {
		t.Parallel()

		vpcs, listErr := other.DescribeVpcs(ctx, &ec2sdk.DescribeVpcsInput{})
		require.NoError(t, listErr)

		for _, v := range vpcs.Vpcs {
			assert.NotEqual(t, vpcID, aws.ToString(v.VpcId))
		}
	})
}

func errorsAsAPI(err error) (smithy.APIError, bool) { return errors.AsType[smithy.APIError](err) }
