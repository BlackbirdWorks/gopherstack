package ec2_test

import (
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ec2sdk "github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/ec2"
)

func TestResourceAccountScope(t *testing.T) {
	t.Parallel()

	h := ec2.NewHandler(ec2.NewInMemoryBackend("000000000000", "us-east-1"))
	a := newAccountEC2Client(t, h, scopeAccountA)
	b := newAccountEC2Client(t, h, scopeAccountB)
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

	key, err := a.CreateKeyPair(ctx, &ec2sdk.CreateKeyPairInput{KeyName: aws.String("scope-key")})
	require.NoError(t, err)

	eni, err := a.CreateNetworkInterface(ctx, &ec2sdk.CreateNetworkInterfaceInput{SubnetId: subnet.Subnet.SubnetId})
	require.NoError(t, err)

	eip, err := a.AllocateAddress(ctx, &ec2sdk.AllocateAddressInput{Domain: ec2types.DomainTypeVpc})
	require.NoError(t, err)

	lt, err := a.CreateLaunchTemplate(ctx, &ec2sdk.CreateLaunchTemplateInput{
		LaunchTemplateName: aws.String("scope-lt"),
		LaunchTemplateData: &ec2types.RequestLaunchTemplateData{InstanceType: ec2types.InstanceTypeT3Micro},
	})
	require.NoError(t, err)

	rtb, err := a.CreateRouteTable(ctx, &ec2sdk.CreateRouteTableInput{VpcId: aws.String(vpcID)})
	require.NoError(t, err)

	ids := map[string]string{
		"vpc": vpcID, "subnet": aws.ToString(subnet.Subnet.SubnetId), "sg": aws.ToString(sg.GroupId),
		"key": aws.ToString(key.KeyPairId), "eni": aws.ToString(eni.NetworkInterface.NetworkInterfaceId),
		"eip": aws.ToString(eip.AllocationId), "lt": aws.ToString(lt.LaunchTemplate.LaunchTemplateId),
		"rtb": aws.ToString(rtb.RouteTable.RouteTableId),
	}

	tests := []struct {
		call func(c *ec2sdk.Client) error
		list func(c *ec2sdk.Client) ([]string, error)
		name string
		code string
	}{
		{
			name: "vpc", code: "InvalidVpcID.NotFound",
			call: func(c *ec2sdk.Client) error {
				_, e := c.DeleteVpc(ctx, &ec2sdk.DeleteVpcInput{VpcId: aws.String(ids["vpc"])})

				return e
			},
			list: func(c *ec2sdk.Client) ([]string, error) {
				o, e := c.DescribeVpcs(ctx, &ec2sdk.DescribeVpcsInput{})
				if e != nil {
					return nil, e
				}

				var out []string
				for _, v := range o.Vpcs {
					out = append(out, aws.ToString(v.VpcId))
				}

				return out, nil
			},
		},
		{
			name: "subnet", code: "InvalidSubnetID.NotFound",
			call: func(c *ec2sdk.Client) error {
				_, e := c.DeleteSubnet(ctx, &ec2sdk.DeleteSubnetInput{SubnetId: aws.String(ids["subnet"])})

				return e
			},
			list: func(c *ec2sdk.Client) ([]string, error) {
				o, e := c.DescribeSubnets(ctx, &ec2sdk.DescribeSubnetsInput{})
				if e != nil {
					return nil, e
				}

				var out []string
				for _, v := range o.Subnets {
					out = append(out, aws.ToString(v.SubnetId))
				}

				return out, nil
			},
		},
		{
			name: "security group", code: "InvalidGroup.NotFound",
			call: func(c *ec2sdk.Client) error {
				_, e := c.DeleteSecurityGroup(ctx, &ec2sdk.DeleteSecurityGroupInput{GroupId: aws.String(ids["sg"])})

				return e
			},
			list: func(c *ec2sdk.Client) ([]string, error) {
				o, e := c.DescribeSecurityGroups(ctx, &ec2sdk.DescribeSecurityGroupsInput{})
				if e != nil {
					return nil, e
				}

				var out []string
				for _, v := range o.SecurityGroups {
					out = append(out, aws.ToString(v.GroupId))
				}

				return out, nil
			},
		},
		{
			name: "key pair", code: "InvalidKeyPair.NotFound",
			call: func(c *ec2sdk.Client) error {
				_, e := c.DeleteKeyPair(ctx, &ec2sdk.DeleteKeyPairInput{KeyName: aws.String("scope-key")})

				return e
			},
			list: func(c *ec2sdk.Client) ([]string, error) {
				o, e := c.DescribeKeyPairs(ctx, &ec2sdk.DescribeKeyPairsInput{})
				if e != nil {
					return nil, e
				}

				var out []string
				for _, v := range o.KeyPairs {
					out = append(out, aws.ToString(v.KeyPairId))
				}

				return out, nil
			},
		},
		{
			name: "network interface", code: "InvalidNetworkInterfaceID.NotFound",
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

				var out []string
				for _, v := range o.NetworkInterfaces {
					out = append(out, aws.ToString(v.NetworkInterfaceId))
				}

				return out, nil
			},
		},
		{
			name: "elastic ip", code: "InvalidAllocationID.NotFound",
			call: func(c *ec2sdk.Client) error {
				_, e := c.ReleaseAddress(ctx, &ec2sdk.ReleaseAddressInput{AllocationId: aws.String(ids["eip"])})

				return e
			},
			list: func(c *ec2sdk.Client) ([]string, error) {
				o, e := c.DescribeAddresses(ctx, &ec2sdk.DescribeAddressesInput{})
				if e != nil {
					return nil, e
				}

				var out []string
				for _, v := range o.Addresses {
					out = append(out, aws.ToString(v.AllocationId))
				}

				return out, nil
			},
		},
		{
			name: "launch template", code: "InvalidLaunchTemplateId.NotFound",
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

				var out []string
				for _, v := range o.LaunchTemplates {
					out = append(out, aws.ToString(v.LaunchTemplateId))
				}

				return out, nil
			},
		},
		{
			name: "route table", code: "InvalidRouteTableID.NotFound",
			call: func(c *ec2sdk.Client) error {
				_, e := c.DeleteRouteTable(ctx, &ec2sdk.DeleteRouteTableInput{RouteTableId: aws.String(ids["rtb"])})

				return e
			},
			list: func(c *ec2sdk.Client) ([]string, error) {
				o, e := c.DescribeRouteTables(ctx, &ec2sdk.DescribeRouteTablesInput{})
				if e != nil {
					return nil, e
				}

				var out []string
				for _, v := range o.RouteTables {
					out = append(out, aws.ToString(v.RouteTableId))
				}

				return out, nil
			},
		},
	}

	keys := map[string]string{
		"vpc": "vpc", "subnet": "subnet", "security group": "sg", "key pair": "key", "network interface": "eni",
		"elastic ip": "eip", "launch template": "lt", "route table": "rtb",
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			callErr := tt.call(b)
			apiErr, ok := errors.AsType[smithy.APIError](callErr)
			require.True(t, ok, "%v", callErr)
			assert.Equal(t, tt.code, apiErr.ErrorCode())

			otherList, listErr := tt.list(b)
			require.NoError(t, listErr)
			assert.NotContains(t, otherList, ids[keys[tt.name]])

			ownList, ownErr := tt.list(a)
			require.NoError(t, ownErr)
			assert.Contains(t, ownList, ids[keys[tt.name]])
		})
	}
}
