package ec2

import (
	"net/url"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func scopeVals(caller string, kv ...string) url.Values {
	v := url.Values{callerAccountParam: {caller}}
	for i := 0; i+1 < len(kv); i += 2 {
		v.Set(kv[i], kv[i+1])
	}

	return v
}

func respStrings(resp any) []string {
	var out []string

	walkStrings(reflect.ValueOf(resp), func(sv reflect.Value) { out = append(out, sv.String()) })

	return out
}

func firstWithPrefix(t *testing.T, resp any, prefix string) string {
	t.Helper()

	for _, s := range respStrings(resp) {
		if strings.HasPrefix(s, prefix) {
			return s
		}
	}

	require.FailNow(t, "no id with prefix "+prefix)

	return ""
}

type scopeKind struct {
	createVals    map[string]string
	name          string
	create        string
	prefix        string
	foreignAction string
	foreignParam  string
	describe      string
	code          string
	releases      bool
}

const (
	scopeAcctA = "111111111111"
	scopeAcctB = "222222222222"
)

func TestResourceAccountScopeKinds(t *testing.T) {
	t.Parallel()

	tests := []scopeKind{
		{name: "egress only igw", create: "CreateEgressOnlyInternetGateway", prefix: prefixEIGW,
			createVals:    map[string]string{"VpcId": "@vpc"},
			foreignAction: "DeleteEgressOnlyInternetGateway", foreignParam: "EgressOnlyInternetGatewayId",
			describe: "DescribeEgressOnlyInternetGateways", code: "InvalidEgressOnlyInternetGatewayID.NotFound"},
		{name: "transit gateway", create: "CreateTransitGateway", prefix: prefixTGW,
			foreignAction: "DeleteTransitGateway", foreignParam: "TransitGatewayId",
			describe: "DescribeTransitGateways", code: "InvalidTransitGatewayID.NotFound"},
		{name: "customer gateway", create: "CreateCustomerGateway", prefix: prefixCGW,
			createVals:    map[string]string{"Type": "ipsec.1", "BgpAsn": "65000", "IpAddress": "203.0.113.12"},
			foreignAction: "DeleteCustomerGateway", foreignParam: "CustomerGatewayId",
			describe: "DescribeCustomerGateways", code: "InvalidCustomerGatewayID.NotFound"},
		{name: "vpn gateway", create: "CreateVpnGateway", prefix: prefixVGW,
			createVals:    map[string]string{"Type": "ipsec.1"},
			foreignAction: "DeleteVpnGateway", foreignParam: "VpnGatewayId",
			describe: "DescribeVpnGateways", code: "InvalidVpnGatewayID.NotFound"},
		{
			name:   "dhcp options",
			create: "CreateDhcpOptions",
			prefix: prefixDHCP,
			createVals: map[string]string{
				"DhcpConfiguration.1.Key":     "domain-name",
				"DhcpConfiguration.1.Value.1": "example.test",
			},
			foreignAction: "DeleteDhcpOptions",
			foreignParam:  "DhcpOptionsId",
			describe:      "DescribeDhcpOptions",
			code:          "InvalidDhcpOptionsID.NotFound",
		},
		{name: "prefix list", create: "CreateManagedPrefixList", prefix: prefixPL,
			createVals:    map[string]string{"PrefixListName": "pl-a", "MaxEntries": "5", "AddressFamily": "IPv4"},
			foreignAction: "DeleteManagedPrefixList", foreignParam: "PrefixListId",
			describe: "DescribeManagedPrefixLists", code: "InvalidPrefixListID.NotFound"},
		{name: "placement group", create: "CreatePlacementGroup", prefix: "scope-pg",
			createVals:    map[string]string{"GroupName": "scope-pg", "Strategy": "cluster"},
			foreignAction: "DeletePlacementGroup", foreignParam: "GroupName",
			describe: "DescribePlacementGroups", code: "InvalidPlacementGroup.Unknown"},
		{name: "carrier gateway", create: "CreateCarrierGateway", prefix: prefixCAGW,
			createVals:    map[string]string{"VpcId": "@vpc"},
			foreignAction: "DeleteCarrierGateway", foreignParam: "CarrierGatewayId",
			describe: "DescribeCarrierGateways", code: "InvalidCarrierGatewayId.NotFound"},
		{name: "traffic mirror filter", create: "CreateTrafficMirrorFilter", prefix: prefixTMF,
			foreignAction: "DeleteTrafficMirrorFilter", foreignParam: "TrafficMirrorFilterId",
			describe: "DescribeTrafficMirrorFilters", code: "InvalidTrafficMirrorFilterId.NotFound"},
		{name: "ipam", create: "CreateIpam", prefix: prefixIPAM,
			foreignAction: "DeleteIpam", foreignParam: "IpamId",
			describe: "DescribeIpams", code: "InvalidIpamId.NotFound"},
		{name: "capacity reservation", create: "CreateCapacityReservation", prefix: prefixCR,
			createVals: map[string]string{
				"InstanceType": "m5.large", "InstancePlatform": "Linux/UNIX",
				"AvailabilityZone": "us-east-1a", "InstanceCount": "1",
			},
			foreignAction: "CancelCapacityReservation", foreignParam: "CapacityReservationId",
			describe: "DescribeCapacityReservations", code: "InvalidCapacityReservationId.NotFound"},
		{name: "dedicated host", create: "AllocateHosts", prefix: prefixHost,
			createVals: map[string]string{
				"InstanceType": "m5.large", "AvailabilityZone": "us-east-1a", "Quantity": "1",
			},
			foreignAction: "ReleaseHosts", foreignParam: "HostId.1",
			describe: "DescribeHosts", code: "InvalidHostID.NotFound"},
		{name: "nat gateway", create: "CreateNatGateway", prefix: prefixNAT,
			createVals:    map[string]string{"SubnetId": "@subnet", "AllocationId": "@eip"},
			foreignAction: "DeleteNatGateway", foreignParam: "NatGatewayId",
			describe: "DescribeNatGateways", code: "InvalidNatGatewayID.NotFound"},
		{name: "vpc peering", create: "CreateVpcPeeringConnection", prefix: prefixPCX,
			createVals:    map[string]string{"VpcId": "@vpc", "PeerVpcId": "@vpc2"},
			foreignAction: "DeleteVpcPeeringConnection", foreignParam: "VpcPeeringConnectionId",
			describe: "DescribeVpcPeeringConnections", code: "InvalidVpcPeeringConnectionID.NotFound"},
		{name: "transit gateway route table", create: "CreateTransitGatewayRouteTable", prefix: prefixTGWRtb,
			createVals:    map[string]string{"TransitGatewayId": "@tgw"},
			foreignAction: "DeleteTransitGatewayRouteTable", foreignParam: "TransitGatewayRouteTableId",
			describe: "DescribeTransitGatewayRouteTables", code: "InvalidTransitGatewayRouteTableId.NotFound"},
		{name: "transit gateway vpc attachment", create: "CreateTransitGatewayVpcAttachment", prefix: prefixTGWAtt,
			createVals:    map[string]string{"TransitGatewayId": "@tgw", "VpcId": "@vpc", "SubnetIds.1": "@subnet"},
			foreignAction: "DeleteTransitGatewayVpcAttachment", foreignParam: "TransitGatewayAttachmentId",
			describe: "DescribeTransitGatewayVpcAttachments", code: "InvalidTransitGatewayAttachmentID.NotFound"},
		{name: "vpn connection", create: "CreateVpnConnection", prefix: prefixVPN,
			createVals:    map[string]string{"Type": "ipsec.1", "CustomerGatewayId": "@cgw", "VpnGatewayId": "@vgw"},
			foreignAction: "DeleteVpnConnection", foreignParam: "VpnConnectionId",
			describe: "DescribeVpnConnections", code: "InvalidVpnConnectionID.NotFound"},
		{name: "network insights path", create: "CreateNetworkInsightsPath", prefix: prefixNIP,
			createVals:    map[string]string{"Source": "@eni", "Protocol": "tcp", "Destination": "@eni"},
			foreignAction: "DeleteNetworkInsightsPath", foreignParam: "NetworkInsightsPathId",
			describe: "DescribeNetworkInsightsPaths", code: "InvalidNetworkInsightsPathId.NotFound"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			runScopeKind(t, tt)
		})
	}
}

func runScopeKind(t *testing.T, tt scopeKind) {
	t.Helper()

	backend := NewInMemoryBackend("000000000000", "us-east-1")
	h := NewHandler(backend)

	mk := func(action, prefix string, kv ...string) string {
		resp, err := h.dispatch(action, scopeVals("", kv...), "r")
		require.NoError(t, err)

		return firstWithPrefix(t, resp, prefix)
	}

	prereq := map[string]func() string{
		"@vpc":  func() string { return mk("CreateVpc", prefixVPC, "CidrBlock", "10.50.0.0/16") },
		"@vpc2": func() string { return mk("CreateVpc", prefixVPC, "CidrBlock", "10.60.0.0/16") },
		"@subnet": func() string {
			return mk(
				"CreateSubnet",
				prefixSubnet,
				"VpcId",
				mk("CreateVpc", prefixVPC, "CidrBlock", "10.70.0.0/16"),
				"CidrBlock",
				"10.70.1.0/24",
			)
		},
		"@eni": func() string {
			return mk(
				"CreateNetworkInterface",
				prefixENI,
				"SubnetId",
				mk(
					"CreateSubnet",
					prefixSubnet,
					"VpcId",
					mk("CreateVpc", prefixVPC, "CidrBlock", "10.80.0.0/16"),
					"CidrBlock",
					"10.80.1.0/24",
				),
			)
		},
		"@eip": func() string { return mk("AllocateAddress", prefixEIP, "Domain", "vpc") },
		"@cgw": func() string {
			return mk(
				"CreateCustomerGateway",
				prefixCGW,
				"Type",
				"ipsec.1",
				"BgpAsn",
				"65000",
				"IpAddress",
				"203.0.113.9",
			)
		},
		"@vgw": func() string { return mk("CreateVpnGateway", prefixVGW, "Type", "ipsec.1") },
		"@ami": func() string {
			inst := mk("RunInstances", "i-", "ImageId", "ami-12345678", "InstanceType", "m5.large",
				"MinCount", "1", "MaxCount", "1")

			return mk("CreateImage", "ami-", "InstanceId", inst, "Name", "usage")
		},
		"@macinstance": func() string {
			return mk("RunInstances", "i-", "ImageId", "ami-12345678", "InstanceType", "mac1.metal",
				"MinCount", "1", "MaxCount", "1")
		},
		"@instance": func() string {
			return mk("RunInstances", "i-", "ImageId", "ami-12345678", "InstanceType", "m5.large",
				"MinCount", "1", "MaxCount", "1")
		},
		"@tgw": func() string { return mk("CreateTransitGateway", prefixTGW) },
	}

	cv := scopeVals(scopeAcctA)

	for k, v := range tt.createVals {
		if f, ok := prereq[v]; ok {
			v = f()
		}

		cv.Set(k, v)
	}

	created, err := h.dispatch(tt.create, cv, "r")
	require.NoError(t, err)

	ref := tt.prefix
	if !strings.HasPrefix(tt.prefix, "scope-") {
		ref = firstWithPrefix(t, created, tt.prefix)
	}

	_, err = h.dispatch(tt.foreignAction, scopeVals(scopeAcctB, tt.foreignParam, ref), "r")
	require.Error(t, err)

	code, _ := opErrCode(err)
	assert.Equal(t, tt.code, code)

	if tt.describe == "" {
		return
	}

	otherList, err := h.dispatch(tt.describe, scopeVals(scopeAcctB), "r")
	require.NoError(t, err)
	assert.NotContains(t, respStrings(otherList), ref)

	ownList, err := h.dispatch(tt.describe, scopeVals(scopeAcctA), "r")
	require.NoError(t, err)
	assert.Contains(t, respStrings(ownList), ref)

	if !tt.releases {
		return
	}

	_, err = h.dispatch(tt.foreignAction, scopeVals(scopeAcctA, tt.foreignParam, ref), "r")
	require.NoError(t, err)

	backend.mu.RLock("test")
	_, owned := backend.resourceOwners[ref]
	backend.mu.RUnlock()

	assert.False(t, owned, "owner entry survives the delete")
}

func TestSlowCreateDoesNotBlockOtherAccounts(t *testing.T) {
	t.Parallel()

	h := NewHandler(NewInMemoryBackend("000000000000", "us-east-1"))
	create := h.ops["CreateVpc"]
	inserted, release := make(chan struct{}), make(chan struct{})
	h.ops["CreateVpc"] = func(vals url.Values, reqID string) (any, error) {
		resp, err := create(vals, reqID)

		close(inserted)
		<-release

		return resp, err
	}

	created := make(chan struct{})

	go func() {
		defer close(created)

		_, err := h.dispatch("CreateVpc", scopeVals("111111111111", "CidrBlock", "10.9.0.0/16"), "r")
		assert.NoError(t, err)
	}()

	<-inserted

	_, err := h.dispatch("DescribeVpcs", scopeVals("222222222222"), "r")
	require.NoError(t, err)

	_, err = h.dispatch(
		"CreateSubnet",
		scopeVals("222222222222", "VpcId", "vpc-missing", "CidrBlock", "10.9.1.0/24"),
		"r",
	)
	require.Error(t, err)

	close(release)
	<-created
}
