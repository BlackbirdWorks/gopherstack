package ec2

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func mustDispatch(t *testing.T, h *Handler, action, caller string, kv ...string) any {
	t.Helper()

	resp, err := h.dispatch(action, scopeVals(caller, kv...), "r")
	require.NoError(t, err, action)

	return resp
}

func notFoundCode(t *testing.T, h *Handler, action, caller string, kv ...string) string {
	t.Helper()

	_, err := h.dispatch(action, scopeVals(caller, kv...), "r")
	require.Error(t, err, action)

	code, _ := opErrCode(err)

	return code
}

func TestTagPayloadIsNotAResourceReference(t *testing.T) {
	t.Parallel()

	h, _ := newFollowHandler()
	vpcA := firstWithPrefix(t, mustDispatch(t, h, "CreateVpc", followAcctA, "CidrBlock", "10.30.0.0/16"), prefixVPC)
	vpcB := firstWithPrefix(t, mustDispatch(t, h, "CreateVpc", followAcctB, "CidrBlock", "10.31.0.0/16"), prefixVPC)

	mustDispatch(t, h, "CreateTags", followAcctB, "ResourceId.1", vpcB, "Tag.1.Key", "peer", "Tag.1.Value", vpcA)

	desc := mustDispatch(t, h, "DescribeVpcs", followAcctB, "VpcId.1", vpcB)
	assert.Contains(t, respStrings(desc), vpcA, "own tag value naming a foreign id must survive")

	pinned := "vpc-0123abcd"
	created := mustDispatch(t, h, "CreateVpc", followAcctB, "CidrBlock", "10.32.0.0/16",
		"TagSpecification.1.ResourceType", "vpc", "TagSpecification.1.Tag.1.Key", "gopherstack:id",
		"TagSpecification.1.Tag.1.Value", pinned)
	require.Contains(t, respStrings(created), pinned)
	assert.Equal(t, "InvalidVpcID.NotFound", notFoundCode(t, h, "DeleteVpc", followAcctA, "VpcId", pinned))
}

func TestOwnershipSurvivesChildDeletesAndFollowsAliases(t *testing.T) {
	t.Parallel()

	h, _ := newFollowHandler()
	vpc := firstWithPrefix(t, mustDispatch(t, h, "CreateVpc", followAcctA, "CidrBlock", "10.33.0.0/16"), prefixVPC)

	mustDispatch(t, h, "CreateTags", followAcctA, "ResourceId.1", vpc, "Tag.1.Key", "k", "Tag.1.Value", "v")
	mustDispatch(t, h, "DeleteTags", followAcctA, "ResourceId.1", vpc, "Tag.1.Key", "k")
	assert.Equal(t, "InvalidVpcID.NotFound", notFoundCode(t, h, "DeleteVpc", followAcctB, "VpcId", vpc))

	lt := firstWithPrefix(t, mustDispatch(t, h, "CreateLaunchTemplate", followAcctA,
		"LaunchTemplateName", "shared-name", "LaunchTemplateData.ImageId", "ami-12345678"), prefixLT)
	mustDispatch(t, h, "DeleteLaunchTemplate", followAcctA, "LaunchTemplateId", lt)
	mustDispatch(t, h, "CreateLaunchTemplate", followAcctB,
		"LaunchTemplateName", "shared-name", "LaunchTemplateData.ImageId", "ami-12345678")
}

func TestImplicitChildrenAreOwned(t *testing.T) {
	t.Parallel()

	h, b := newFollowHandler()
	vpc := firstWithPrefix(t, mustDispatch(t, h, "CreateVpc", followAcctA, "CidrBlock", "10.34.0.0/16"), prefixVPC)

	var sg string

	for _, g := range b.DescribeSecurityGroups(nil) {
		if g.VPCID == vpc {
			sg = g.ID
		}
	}

	require.NotEmpty(t, sg)
	assert.Equal(t, "InvalidGroup.NotFound", notFoundCode(t, h, "DeleteSecurityGroup", followAcctB, "GroupId", sg))

	subnet := firstWithPrefix(t, mustDispatch(t, h, "CreateSubnet", followAcctA, "VpcId", vpc,
		"CidrBlock", "10.34.1.0/24"), prefixSubnet)
	inst := firstWithPrefix(t, mustDispatch(t, h, "RunInstances", followAcctA, "ImageId", "ami-12345678",
		"InstanceType", "m5.large", "MinCount", "1", "MaxCount", "1", "SubnetId", subnet), "i-")

	var eni string

	for _, n := range b.DescribeNetworkInterfaces(nil) {
		if n.InstanceID == inst {
			eni = n.ID
		}
	}

	require.NotEmpty(t, eni)
	assert.Equal(t, "InvalidNetworkInterfaceID.NotFound",
		notFoundCode(t, h, "DeleteNetworkInterface", followAcctB, "NetworkInterfaceId", eni))
}

func TestInstanceAndVolumeResponsesAreScoped(t *testing.T) {
	t.Parallel()

	h, _ := newFollowHandler()
	inst := firstWithPrefix(t, mustDispatch(t, h, "RunInstances", followAcctA, "ImageId", "ami-12345678",
		"InstanceType", "m5.large", "MinCount", "1", "MaxCount", "1"), "i-")
	vol := firstWithPrefix(t, mustDispatch(t, h, "CreateVolume", followAcctA, "AvailabilityZone", "us-east-1a",
		"Size", "1"), "vol-")

	mustDispatch(t, h, "CreateTags", followAcctA, "ResourceId.1", inst, "ResourceId.2", vol,
		"Tag.1.Key", "k", "Tag.1.Value", "v")

	tests := []struct {
		name   string
		action string
		id     string
	}{
		{"describe tags instance", "DescribeTags", inst},
		{"describe tags volume", "DescribeTags", vol},
		{"instance status", "DescribeInstanceStatus", inst},
		{"volume status", "DescribeVolumeStatus", vol},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			own := mustDispatch(t, h, tt.action, followAcctA, "IncludeAllInstances", "true")
			assert.Contains(t, respStrings(own), tt.id)

			other := mustDispatch(t, h, tt.action, followAcctB, "IncludeAllInstances", "true")
			assert.NotContains(t, respStrings(other), tt.id)
		})
	}
}

func TestStartedAnalysesAndFilterRulesAreOwned(t *testing.T) {
	t.Parallel()

	h, _ := newFollowHandler()
	filter := firstWithPrefix(t, mustDispatch(t, h, "CreateTrafficMirrorFilter", followAcctA), prefixTMF)
	rule := firstWithPrefix(t, mustDispatch(t, h, "CreateTrafficMirrorFilterRule", followAcctA,
		"TrafficMirrorFilterId", filter, "TrafficDirection", "ingress", "RuleNumber", "1", "RuleAction", "accept",
		"SourceCidrBlock", "10.0.0.0/8", "DestinationCidrBlock", "10.0.0.0/8"), prefixTMFR)

	assert.Equal(t, "InvalidTrafficMirrorFilterRuleId.NotFound",
		notFoundCode(t, h, "DeleteTrafficMirrorFilterRule", followAcctB, "TrafficMirrorFilterRuleId", rule))

	for _, name := range []string{"StartNetworkInsightsAnalysis", "StartNetworkInsightsAccessScopeAnalysis"} {
		assert.Contains(t, scopedCreates(), name)
	}
}

func TestOwnerIDResourcesAreClaimedByIndex(t *testing.T) {
	t.Parallel()

	h, b := newFollowHandler()
	inst := firstWithPrefix(t, mustDispatch(t, h, "RunInstances", "", "ImageId", "ami-12345678",
		"InstanceType", "m5.large", "MinCount", "1", "MaxCount", "1"), "i-")
	vol := firstWithPrefix(
		t,
		mustDispatch(t, h, "CreateVolume", "", "AvailabilityZone", "us-east-1a", "Size", "1"),
		"vol-",
	)

	b.ClaimResources(followAcctA, []string{inst, vol})

	assert.Equal(t, "InvalidInstanceID.NotFound",
		notFoundCode(t, h, "TerminateInstances", followAcctB, "InstanceId.1", inst))
	assert.Equal(t, "InvalidVolume.NotFound", notFoundCode(t, h, "DeleteVolume", followAcctB, "VolumeId", vol))

	for _, id := range []string{inst, vol} {
		assert.True(t, strings.HasPrefix(id, "i-") || strings.HasPrefix(id, "vol-"))
	}
}

func TestVolumeAndLaunchTemplateNameReferences(t *testing.T) {
	t.Parallel()

	h, _ := newFollowHandler()
	vol := firstWithPrefix(
		t,
		mustDispatch(t, h, "CreateVolume", followAcctA, "AvailabilityZone", "us-east-1a", "Size", "1"),
		"vol-",
	)

	assert.Equal(t, "InvalidVolume.NotFound", notFoundCode(t, h, "CopyVolumes", followAcctB, "SourceVolumeId", vol))

	mustDispatch(t, h, "CreateLaunchTemplate", followAcctA, "LaunchTemplateName", "private-template",
		"LaunchTemplateData.ImageId", "ami-12345678", "LaunchTemplateData.InstanceType", "m5.large")

	assert.Equal(t, "InvalidLaunchTemplateName.NotFoundException", notFoundCode(t, h, "RunInstances", followAcctB,
		"ImageId", "ami-12345678", "InstanceType", "m5.large", "MinCount", "1", "MaxCount", "1",
		"LaunchTemplate.LaunchTemplateName", "private-template"))
}

func TestIPv6CidrAssociationFollowsItsVpc(t *testing.T) {
	t.Parallel()

	h, _ := newFollowHandler()
	vpc := firstWithPrefix(t, mustDispatch(t, h, "CreateVpc", followAcctA, "CidrBlock", "10.35.0.0/16"), prefixVPC)
	assoc := firstWithPrefix(t, mustDispatch(t, h, "AssociateVpcCidrBlock", followAcctA, "VpcId", vpc,
		"AmazonProvidedIpv6CidrBlock", "true"), "vpc-cidr-assoc-")

	assert.Equal(t, "InvalidAssociationID.NotFound",
		notFoundCode(t, h, "DisassociateVpcCidrBlock", followAcctB, "AssociationId", assoc))
}

func TestSupportabilityInputsAreBounded(t *testing.T) {
	t.Parallel()

	_, b := newFollowHandler()
	zone := availabilityZoneID(b.DescribeAvailabilityZones(b.Region)[0])

	single, _ := b.SupportabilityScores(
		[]string{zone},
		[]string{"m5.large"},
		150,
		supportUnitInstances,
		supportMarketOD,
	)
	doubled, rows := b.SupportabilityScores(
		[]string{zone, zone, zone, zone, zone},
		[]string{"m5.large", "m5.large"},
		150,
		supportUnitInstances,
		supportMarketOD,
	)

	assert.Equal(t, single, doubled)
	assert.Len(t, rows, 1)

	h, _ := newFollowHandler()
	code := notFoundCode(t, h, "GetCapacityManagerSupportabilityScores", "",
		"CapacityAmount", "3074457345618258603", "CapacityUnit", "instances", "MarketType", "on-demand",
		"CapacityAvailabilityZoneId.1", zone, "InstanceType.1", "m5.large")
	assert.Equal(t, "InvalidParameterValue", code)
}

func TestStrictImageModeReachesRegionalPeers(t *testing.T) {
	t.Parallel()

	h, _ := newFollowHandler()
	h.EnableRegions(t.Context())
	h.SetStrictImageIDs(true)

	peer := h.peers.Get("eu-west-1")
	require.NotNil(t, peer)
	require.Error(t, peer.requireRegisteredImage("ami-0123456789abcdef0"))

	h.SetStrictImageIDs(false)
	require.NoError(t, peer.requireRegisteredImage("ami-0123456789abcdef0"))
}

func TestImageFindingsHideUnsharedForeignImages(t *testing.T) {
	t.Parallel()

	h, _ := newFollowHandler()
	img := firstWithPrefix(t, mustDispatch(t, h, "RegisterImage", followAcctA, "Name", "private-ami",
		"Architecture", "x86_64"), "ami-")

	mustDispatch(t, h, "GetImageFindings", followAcctA, "ImageId", img)
	assert.Equal(t, "InvalidAMIID.NotFound", notFoundCode(t, h, "GetImageFindings", followAcctB, "ImageId", img))
}

type discoveringCompute struct {
	Compute

	found []DiscoveredImage
}

func (d discoveringCompute) DiscoverImages(context.Context) ([]DiscoveredImage, error) {
	return d.found, nil
}

func (d discoveringCompute) CommitInstance(context.Context, string, string, string) (string, error) {
	return "", nil
}

func (d discoveringCompute) RemoveImage(context.Context, string) error { return nil }

func TestStrictImageModeDiscoversLocalDockerImages(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		imageID string
		wantErr bool
	}{
		{name: "local tagged image", imageID: "ami-0123456789abcdef0"},
		{name: "unknown image", imageID: "ami-0fedcba9876543210", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			h, b := newFollowHandler()
			b.WithCompute(discoveringCompute{found: []DiscoveredImage{
				{AMIID: "ami-0123456789abcdef0", Name: "web", DockerRef: "gopherstack-ec2/web:ami-0123456789abcdef0"},
			}})
			h.SetStrictImageIDs(true)

			err := h.requireRegisteredImage(tt.imageID)
			if tt.wantErr {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)
		})
	}
}

func TestVirtualEdgeAllocatedBlocksPassTheRouteFilter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		spec VirtualEdgeAllowedAdvertisementSpec
	}{
		{name: "v4", spec: VirtualEdgeAllowedAdvertisementSpec{Ipv4NetmaskLength: 29}},
		{name: "v6", spec: VirtualEdgeAllowedAdvertisementSpec{Ipv6NetmaskLength: 56}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, b := newFollowHandler()
			net, err := b.CreateSecondaryNetworkFromSpec(SecondaryNetworkSpec{
				NetworkType:      secondaryNetworkTypeVirtualEdge,
				VlanMode:         secondaryVlanModeAccess,
				AvailabilityZone: "us-east-1a",
			})
			require.NoError(t, err)

			gw, err := b.CreateVirtualEdgeNetworkGateway(net.SecondaryNetworkID, "", nil)
			require.NoError(t, err)

			spec := tt.spec
			spec.GatewayID = gw.ID
			adv, err := b.CreateVirtualEdgeNetworkGatewayAllowedAdvertisement(spec)
			require.NoError(t, err)

			r := &VirtualEdgeRoute{
				Ipv4DestinationCidrBlock: adv.Ipv4CidrBlock, Ipv6DestinationCidrBlock: adv.Ipv6CidrBlock,
				ReachabilityScopes: []string{vengScopeInternet},
			}

			b.mu.RLock("test")
			reason := b.routeFilteredReasonLocked(&VirtualEdgeRouteTable{GatewayID: gw.ID}, r, vengScopeInternet)
			b.mu.RUnlock()

			assert.Empty(t, reason)
		})
	}
}
