package ec2

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	followAcctA = "111111111111"
	followAcctB = "222222222222"
)

func newFollowHandler() (*Handler, *InMemoryBackend) {
	b := NewInMemoryBackend("000000000000", "us-east-1")

	return NewHandler(b), b
}

func TestLaunchedInstancesInheritOwner(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		action string
		kv     []string
	}{
		{name: "spot instances", action: "RequestSpotInstances", kv: []string{
			"LaunchSpecification.ImageId", "ami-12345678", "LaunchSpecification.InstanceType", "m5.large",
		}},
		{name: "spot fleet", action: "RequestSpotFleet", kv: []string{
			"SpotFleetRequestConfig.TargetCapacity", "1",
			"SpotFleetRequestConfig.IamFleetRole", "arn:aws:iam::000000000000:role/fleet-role",
			"SpotFleetRequestConfig.LaunchSpecifications.1.ImageId", "ami-12345678",
			"SpotFleetRequestConfig.LaunchSpecifications.1.InstanceType", "m5.large",
		}},
		{name: "ec2 fleet", action: "CreateFleet", kv: []string{
			"TargetCapacitySpecification.TotalTargetCapacity", "1", "Type", "instant",
			"LaunchTemplateConfigs.1.LaunchTemplateSpecification.LaunchTemplateId", "@lt",
			"LaunchTemplateConfigs.1.LaunchTemplateSpecification.Version", "1",
		}},
		{name: "scheduled instances", action: "RunScheduledInstances", kv: []string{
			"ScheduledInstanceId", "sci-seed", "InstanceCount", "1", "LaunchSpecification.ImageId", "ami-12345678",
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			h, b := newFollowHandler()

			vals := scopeVals(followAcctA)

			for i := 0; i+1 < len(tt.kv); i += 2 {
				v := tt.kv[i+1]
				if v == "@lt" {
					lt, err := h.dispatch("CreateLaunchTemplate", scopeVals("",
						"LaunchTemplateName", "scope-lt", "LaunchTemplateData.ImageId", "ami-12345678",
						"LaunchTemplateData.InstanceType", "m5.large"), "r")
					require.NoError(t, err)

					v = firstWithPrefix(t, lt, prefixLT)
				}

				vals.Set(tt.kv[i], v)
			}

			if tt.action == "RunScheduledInstances" {
				b.scheduledInstances.Put(&ScheduledInstance{
					ScheduledInstanceID: "sci-seed", InstanceType: "m5.large", InstanceCount: 1,
					NextSlotStartTime: time.Now(),
				})
			}

			_, err := h.dispatch(tt.action, vals, "r")
			require.NoError(t, err)

			listed, err := h.dispatch("DescribeInstances", scopeVals(""), "r")
			require.NoError(t, err)

			var ids []string

			for _, s := range respStrings(listed) {
				if strings.HasPrefix(s, "i-") {
					ids = append(ids, s)
				}
			}

			require.NotEmpty(t, ids, "the action must launch an instance")

			other, err := h.dispatch("DescribeInstances", scopeVals(followAcctB), "r")
			require.NoError(t, err)

			for _, id := range ids {
				assert.NotContains(t, respStrings(other), id)
			}

			own, err := h.dispatch("DescribeInstances", scopeVals(followAcctA), "r")
			require.NoError(t, err)
			assert.Contains(t, respStrings(own), ids[0])

			_, err = h.dispatch("TerminateInstances", scopeVals(followAcctB, "InstanceId.1", ids[0]), "r")
			require.Error(t, err)

			code, _ := opErrCode(err)
			assert.Equal(t, "InvalidInstanceID.NotFound", code)
		})
	}
}

func TestTagCallsAreOwnerChecked(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		create string
		prefix string
		code   string
		kv     []string
	}{
		{name: "instance", create: "RunInstances", prefix: "i-", code: "InvalidInstanceID.NotFound",
			kv: []string{"ImageId", "ami-12345678", "InstanceType", "m5.large", "MinCount", "1", "MaxCount", "1"}},
		{name: "volume", create: "CreateVolume", prefix: "vol-", code: "InvalidVolume.NotFound",
			kv: []string{"AvailabilityZone", "us-east-1a", "Size", "1"}},
	}

	for _, tt := range tests {
		for _, action := range []string{"CreateTags", "DeleteTags"} {
			t.Run(tt.name+" "+action, func(t *testing.T) {
				t.Parallel()

				h, _ := newFollowHandler()

				created, err := h.dispatch(tt.create, scopeVals(followAcctA, tt.kv...), "r")
				require.NoError(t, err)

				id := firstWithPrefix(t, created, tt.prefix)
				tagKV := []string{"ResourceId.1", id, "Tag.1.Key", "k", "Tag.1.Value", "v"}

				_, tagErr := h.dispatch(action, scopeVals(followAcctB, tagKV...), "r")
				require.Error(t, tagErr)

				code, _ := opErrCode(tagErr)
				assert.Equal(t, tt.code, code)

				_, tagErr = h.dispatch(action, scopeVals(followAcctA, tagKV...), "r")
				require.NoError(t, tagErr)
			})
		}
	}
}

func TestAssociationAndAttachmentIDsFollowTheirParent(t *testing.T) {
	t.Parallel()

	h, _ := newFollowHandler()
	mk := func(caller, action, prefix string, kv ...string) string {
		resp, err := h.dispatch(action, scopeVals(caller, kv...), "r")
		require.NoError(t, err)

		return firstWithPrefix(t, resp, prefix)
	}

	vpc := mk(followAcctA, "CreateVpc", prefixVPC, "CidrBlock", "10.20.0.0/16")
	subnet := mk(followAcctA, "CreateSubnet", prefixSubnet, "VpcId", vpc, "CidrBlock", "10.20.1.0/24")
	rtb := mk(followAcctA, "CreateRouteTable", prefixRTB, "VpcId", vpc)
	rtbAssoc := mk(followAcctA, "AssociateRouteTable", "rtbassoc-", "RouteTableId", rtb, "SubnetId", subnet)
	eni := mk(followAcctA, "CreateNetworkInterface", prefixENI, "SubnetId", subnet)
	eip := mk(followAcctA, "AllocateAddress", prefixEIP, "Domain", "vpc")
	eipAssoc := mk(followAcctA, "AssociateAddress", "eipassoc-", "AllocationId", eip, "NetworkInterfaceId", eni)
	inst := mk(followAcctA, "RunInstances", "i-", "ImageId", "ami-12345678", "InstanceType", "m5.large",
		"MinCount", "1", "MaxCount", "1", "SubnetId", subnet)
	attach := mk(followAcctA, "AttachNetworkInterface", "eni-attach-", "NetworkInterfaceId", eni,
		"InstanceId", inst, "DeviceIndex", "1")
	cidrAssoc := mk(followAcctA, "AssociateVpcCidrBlock", "vpc-cidr-assoc-", "VpcId", vpc, "CidrBlock", "10.21.0.0/16")

	igw := mk(followAcctA, "CreateInternetGateway", prefixIGW)
	_, err := h.dispatch("AttachInternetGateway", scopeVals(followAcctA, "InternetGatewayId", igw, "VpcId", vpc), "r")
	require.NoError(t, err)

	tests := []struct {
		name   string
		action string
		key    string
		id     string
		code   string
	}{
		{
			"disassociate route table",
			"DisassociateRouteTable",
			"AssociationId",
			rtbAssoc,
			"InvalidAssociationID.NotFound",
		},
		{"disassociate address", "DisassociateAddress", "AssociationId", eipAssoc, "InvalidAssociationID.NotFound"},
		{"detach network interface", "DetachNetworkInterface", "AttachmentId", attach, "InvalidAttachmentID.NotFound"},
		{"disassociate vpc cidr block", "DisassociateVpcCidrBlock", "AssociationId", cidrAssoc,
			"InvalidAssociationID.NotFound"},
		{
			"detach internet gateway",
			"DetachInternetGateway",
			"InternetGatewayId",
			igw,
			"InvalidInternetGatewayID.NotFound",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			vals := scopeVals(followAcctB, tt.key, tt.id)
			if tt.action == "DetachInternetGateway" {
				vals.Set("VpcId", vpc)
			}

			for range 30 {
				_, callErr := h.dispatch(tt.action, vals, "r")
				require.Error(t, callErr)

				code, _ := opErrCode(callErr)
				assert.Equal(t, tt.code, code, "the reported kind must not depend on map order")
			}
		})
	}
}
