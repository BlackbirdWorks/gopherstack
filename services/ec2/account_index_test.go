package ec2_test

import (
	"context"
	"errors"
	"maps"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ec2sdk "github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/ec2"
)

type scopeCase struct {
	call func(c *ec2sdk.Client) error
	list func(c *ec2sdk.Client) ([]string, error)
	name string
	code string
	id   string
}

func idsOf[T any](items []T, id func(T) *string) []string {
	out := make([]string, 0, len(items))
	for _, v := range items {
		out = append(out, aws.ToString(id(v)))
	}

	return out
}

func seedNetworkResources(t *testing.T, a *ec2sdk.Client) map[string]string {
	t.Helper()

	ctx := t.Context()

	vpc, err := a.CreateVpc(ctx, &ec2sdk.CreateVpcInput{CidrBlock: aws.String("10.9.0.0/16")})
	require.NoError(t, err)

	vpcID := aws.ToString(vpc.Vpc.VpcId)

	subnet, err := a.CreateSubnet(
		ctx,
		&ec2sdk.CreateSubnetInput{VpcId: aws.String(vpcID), CidrBlock: aws.String("10.9.1.0/24")},
	)
	require.NoError(t, err)

	sg, err := a.CreateSecurityGroup(ctx, &ec2sdk.CreateSecurityGroupInput{
		GroupName: aws.String("scope-sg"), Description: aws.String("d"), VpcId: aws.String(vpcID),
	})
	require.NoError(t, err)

	rtb, err := a.CreateRouteTable(ctx, &ec2sdk.CreateRouteTableInput{VpcId: aws.String(vpcID)})
	require.NoError(t, err)

	return map[string]string{
		"vpc": vpcID, "subnet": aws.ToString(subnet.Subnet.SubnetId), "sg": aws.ToString(sg.GroupId),
		"rtb": aws.ToString(rtb.RouteTable.RouteTableId),
	}
}

func seedOtherResources(t *testing.T, a *ec2sdk.Client, subnetID string) map[string]string {
	t.Helper()

	ctx := t.Context()

	key, err := a.CreateKeyPair(ctx, &ec2sdk.CreateKeyPairInput{KeyName: aws.String("scope-key")})
	require.NoError(t, err)

	eni, err := a.CreateNetworkInterface(ctx, &ec2sdk.CreateNetworkInterfaceInput{SubnetId: aws.String(subnetID)})
	require.NoError(t, err)

	eip, err := a.AllocateAddress(ctx, &ec2sdk.AllocateAddressInput{Domain: ec2types.DomainTypeVpc})
	require.NoError(t, err)

	lt, err := a.CreateLaunchTemplate(ctx, &ec2sdk.CreateLaunchTemplateInput{
		LaunchTemplateName: aws.String("scope-lt"),
		LaunchTemplateData: &ec2types.RequestLaunchTemplateData{InstanceType: ec2types.InstanceTypeT3Micro},
	})
	require.NoError(t, err)

	return map[string]string{
		"key": aws.ToString(key.KeyPairId), "eni": aws.ToString(eni.NetworkInterface.NetworkInterfaceId),
		"eip": aws.ToString(eip.AllocationId), "lt": aws.ToString(lt.LaunchTemplate.LaunchTemplateId),
	}
}

func networkScopeCases(ctx context.Context, ids map[string]string) []scopeCase {
	return []scopeCase{
		{
			name: "vpc", code: "InvalidVpcID.NotFound", id: ids["vpc"],
			call: func(c *ec2sdk.Client) error {
				_, e := c.DeleteVpc(ctx, &ec2sdk.DeleteVpcInput{VpcId: aws.String(ids["vpc"])})

				return e
			},
			list: func(c *ec2sdk.Client) ([]string, error) {
				o, e := c.DescribeVpcs(ctx, &ec2sdk.DescribeVpcsInput{})
				if e != nil {
					return nil, e
				}

				return idsOf(o.Vpcs, func(v ec2types.Vpc) *string { return v.VpcId }), nil
			},
		},
		{
			name: "subnet", code: "InvalidSubnetID.NotFound", id: ids["subnet"],
			call: func(c *ec2sdk.Client) error {
				_, e := c.DeleteSubnet(ctx, &ec2sdk.DeleteSubnetInput{SubnetId: aws.String(ids["subnet"])})

				return e
			},
			list: func(c *ec2sdk.Client) ([]string, error) {
				o, e := c.DescribeSubnets(ctx, &ec2sdk.DescribeSubnetsInput{})
				if e != nil {
					return nil, e
				}

				return idsOf(o.Subnets, func(v ec2types.Subnet) *string { return v.SubnetId }), nil
			},
		},
		{
			name: "security group", code: "InvalidGroup.NotFound", id: ids["sg"],
			call: func(c *ec2sdk.Client) error {
				_, e := c.DeleteSecurityGroup(ctx, &ec2sdk.DeleteSecurityGroupInput{GroupId: aws.String(ids["sg"])})

				return e
			},
			list: func(c *ec2sdk.Client) ([]string, error) {
				o, e := c.DescribeSecurityGroups(ctx, &ec2sdk.DescribeSecurityGroupsInput{})
				if e != nil {
					return nil, e
				}

				return idsOf(o.SecurityGroups, func(v ec2types.SecurityGroup) *string { return v.GroupId }), nil
			},
		},
		{
			name: "route table", code: "InvalidRouteTableID.NotFound", id: ids["rtb"],
			call: func(c *ec2sdk.Client) error {
				_, e := c.DeleteRouteTable(ctx, &ec2sdk.DeleteRouteTableInput{RouteTableId: aws.String(ids["rtb"])})

				return e
			},
			list: func(c *ec2sdk.Client) ([]string, error) {
				o, e := c.DescribeRouteTables(ctx, &ec2sdk.DescribeRouteTablesInput{})
				if e != nil {
					return nil, e
				}

				return idsOf(o.RouteTables, func(v ec2types.RouteTable) *string { return v.RouteTableId }), nil
			},
		},
	}
}

func otherScopeCases(ctx context.Context, ids map[string]string) []scopeCase {
	return []scopeCase{
		{
			name: "key pair", code: "InvalidKeyPair.NotFound", id: ids["key"],
			call: func(c *ec2sdk.Client) error {
				_, e := c.DeleteKeyPair(ctx, &ec2sdk.DeleteKeyPairInput{KeyName: aws.String("scope-key")})

				return e
			},
			list: func(c *ec2sdk.Client) ([]string, error) {
				o, e := c.DescribeKeyPairs(ctx, &ec2sdk.DescribeKeyPairsInput{})
				if e != nil {
					return nil, e
				}

				return idsOf(o.KeyPairs, func(v ec2types.KeyPairInfo) *string { return v.KeyPairId }), nil
			},
		},
		{
			name: "network interface", code: "InvalidNetworkInterfaceID.NotFound", id: ids["eni"],
			call: func(c *ec2sdk.Client) error {
				_, e := c.DeleteNetworkInterface(
					ctx,
					&ec2sdk.DeleteNetworkInterfaceInput{NetworkInterfaceId: aws.String(ids["eni"])},
				)

				return e
			},
			list: func(c *ec2sdk.Client) ([]string, error) {
				o, e := c.DescribeNetworkInterfaces(ctx, &ec2sdk.DescribeNetworkInterfacesInput{})
				if e != nil {
					return nil, e
				}

				return idsOf(o.NetworkInterfaces, func(v ec2types.NetworkInterface) *string {
					return v.NetworkInterfaceId
				}), nil
			},
		},
		{
			name: "elastic ip", code: "InvalidAllocationID.NotFound", id: ids["eip"],
			call: func(c *ec2sdk.Client) error {
				_, e := c.ReleaseAddress(ctx, &ec2sdk.ReleaseAddressInput{AllocationId: aws.String(ids["eip"])})

				return e
			},
			list: func(c *ec2sdk.Client) ([]string, error) {
				o, e := c.DescribeAddresses(ctx, &ec2sdk.DescribeAddressesInput{})
				if e != nil {
					return nil, e
				}

				return idsOf(o.Addresses, func(v ec2types.Address) *string { return v.AllocationId }), nil
			},
		},
		{
			name: "launch template", code: "InvalidLaunchTemplateId.NotFound", id: ids["lt"],
			call: func(c *ec2sdk.Client) error {
				_, e := c.DeleteLaunchTemplate(
					ctx,
					&ec2sdk.DeleteLaunchTemplateInput{LaunchTemplateId: aws.String(ids["lt"])},
				)

				return e
			},
			list: func(c *ec2sdk.Client) ([]string, error) {
				o, e := c.DescribeLaunchTemplates(ctx, &ec2sdk.DescribeLaunchTemplatesInput{})
				if e != nil {
					return nil, e
				}

				return idsOf(
					o.LaunchTemplates,
					func(v ec2types.LaunchTemplate) *string { return v.LaunchTemplateId },
				), nil
			},
		},
	}
}

func TestResourceAccountScope(t *testing.T) {
	t.Parallel()

	h := ec2.NewHandler(ec2.NewInMemoryBackend("000000000000", "us-east-1"))
	a := newAccountEC2Client(t, h, scopeAccountA)
	b := newAccountEC2Client(t, h, scopeAccountB)

	ids := seedNetworkResources(t, a)
	maps.Copy(ids, seedOtherResources(t, a, ids["subnet"]))

	tests := append(networkScopeCases(t.Context(), ids), otherScopeCases(t.Context(), ids)...)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			callErr := tt.call(b)
			apiErr, ok := errors.AsType[smithy.APIError](callErr)
			require.True(t, ok, "%v", callErr)
			assert.Equal(t, tt.code, apiErr.ErrorCode())

			otherList, listErr := tt.list(b)
			require.NoError(t, listErr)
			assert.NotContains(t, otherList, tt.id)

			ownList, ownErr := tt.list(a)
			require.NoError(t, ownErr)
			assert.Contains(t, ownList, tt.id)
		})
	}
}
