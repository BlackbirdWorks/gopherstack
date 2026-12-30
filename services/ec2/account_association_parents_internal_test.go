package ec2

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type assocCase struct {
	insert func(b *InMemoryBackend)
	name   string
	action string
	param  string
	id     string
	parent string
}

func assocCases() []assocCase {
	return []assocCase{
		{name: "iam instance profile", action: "DisassociateIamInstanceProfile", param: "AssociationId",
			id: "iip-assoc-1", parent: "i-owned1",
			insert: func(b *InMemoryBackend) {
				b.instances.Put(&Instance{ID: "i-owned1", OwnerID: scopeAcctA})
				b.iamAssociations.Put(
					&IamInstanceProfileAssociation{AssociationID: "iip-assoc-1", InstanceID: "i-owned1"},
				)
			}},
		{name: "subnet cidr", action: "DisassociateSubnetCidrBlock", param: "AssociationId",
			id: "subnet-cidr-assoc-1", parent: "subnet-owned1",
			insert: func(b *InMemoryBackend) {
				b.subnetCIDRAssociations["subnet-owned1"] = []*SubnetCIDRAssociation{
					{AssociationID: "subnet-cidr-assoc-1"},
				}
			}},
		{name: "client vpn", action: "DisassociateClientVpnTargetNetwork", param: "AssociationId",
			id: "cvpn-assoc-1", parent: "cvpn-endpoint-owned1",
			insert: func(b *InMemoryBackend) {
				b.clientVpnEndpoints.Put(&ClientVpnEndpoint{
					ClientVpnEndpointID: "cvpn-endpoint-owned1",
					TargetNetworks:      []*ClientVpnTargetNetwork{{AssociationID: "cvpn-assoc-1"}},
				})
			}},
		{name: "secondary network acl", action: "DeleteSecondaryNetworkAclAssociation",
			param: "SecondaryNetworkAclAssociationId", id: "secnacl-assoc-1", parent: "secnacl-owned1",
			insert: func(b *InMemoryBackend) {
				b.secondaryNetworkACLAssociations.Put(&SecondaryNetworkACLAssociation{
					AssociationID: "secnacl-assoc-1", ACLID: "secnacl-owned1",
				})
			}},
		{name: "virtual edge route table", action: "DeleteVirtualEdgeNetworkGatewayRouteTableAssociation",
			param: "AssociationId", id: "vengrtbassoc-1", parent: "secsubnet-owned1",
			insert: func(b *InMemoryBackend) {
				b.virtualEdgeRouteTableAssociations.Put(&VirtualEdgeRouteTableAssociation{
					ID: "vengrtbassoc-1", SecondarySubnetID: "secsubnet-owned1",
				})
			}},
		{name: "trunk interface", action: "DisassociateTrunkInterface", param: "AssociationId",
			id: "trunk-assoc-1", parent: "eni-owned1",
			insert: func(b *InMemoryBackend) {
				b.trunkInterfaceAssociations.Put(&TrunkInterfaceAssociation{
					AssociationID: "trunk-assoc-1", TrunkInterfaceID: "eni-owned1",
				})
			}},
		{
			name:   "local gateway vpc",
			action: "DeleteLocalGatewayRouteTableVpcAssociation",
			param:  "LocalGatewayRouteTableVpcAssociationId",
			id:     "lgw-route-table-vpc-assoc-1",
			parent: "lgw-rtb-owned1",
			insert: func(b *InMemoryBackend) {
				b.localGatewayRouteTableVpcAssociations.Put(&LocalGatewayRouteTableVpcAssociation{
					LocalGatewayRouteTableVpcAssociationID: "lgw-route-table-vpc-assoc-1",
					LocalGatewayRouteTableID:               "lgw-rtb-owned1",
				})
			},
		},
		{name: "local gateway interface group", action: "DeleteLocalGatewayRouteTableVirtualInterfaceGroupAssociation",
			param: "LocalGatewayRouteTableVirtualInterfaceGroupAssociationId",
			id:    "lgw-route-table-virtual-interface-group-assoc-1", parent: "lgw-rtb-owned1",
			insert: func(b *InMemoryBackend) {
				b.localGatewayRouteTableVifGroupAssociations.Put(
					&LocalGatewayRouteTableVirtualInterfaceGroupAssociation{
						LocalGatewayRouteTableVirtualInterfaceGroupAssociationID: "lgw-route-table-virtual-interface-group-assoc-1",
						LocalGatewayRouteTableID:                                 "lgw-rtb-owned1",
					},
				)
			}},
	}
}

func TestAssociationIDsResolveToTheirParent(t *testing.T) {
	t.Parallel()

	for _, tt := range assocCases() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := NewInMemoryBackend("000000000000", "us-east-1")
			h := NewHandler(b)
			tt.insert(b)
			b.ClaimResources(scopeAcctA, []string{tt.parent, "igw-dummy"})

			assert.Equal(t, tt.parent, b.AssociationParent(tt.id))
			assert.Equal(
				t,
				errCodeInvalidAssociationIDNotFound,
				notFoundCode(t, h, tt.action, scopeAcctB, tt.param, tt.id),
			)

			_, err := h.dispatch(tt.action, scopeVals(scopeAcctA, tt.param, tt.id), "r")
			if err != nil {
				code, _ := opErrCode(err)
				assert.NotEqual(t, errCodeInvalidAssociationIDNotFound, code, "the owner is shut out")
			}

			require.NotEmpty(t, tt.parent)
		})
	}
}
