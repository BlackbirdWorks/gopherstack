// Package ec2net wires services that resolve or validate EC2 network resources through the EC2 backend.
package ec2net

import (
	"context"
	"net/netip"
	"slices"
	"strings"

	"github.com/blackbirdworks/gopherstack/internal/wiring/common"
	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	acmbackend "github.com/blackbirdworks/gopherstack/services/acm"
	directconnectbackend "github.com/blackbirdworks/gopherstack/services/directconnect"
	ec2backend "github.com/blackbirdworks/gopherstack/services/ec2"
	efsbackend "github.com/blackbirdworks/gopherstack/services/efs"
	elbbackend "github.com/blackbirdworks/gopherstack/services/elb"
	elbv2backend "github.com/blackbirdworks/gopherstack/services/elbv2"
	iambackend "github.com/blackbirdworks/gopherstack/services/iam"
	inspector2backend "github.com/blackbirdworks/gopherstack/services/inspector2"
	networkmanagerbackend "github.com/blackbirdworks/gopherstack/services/networkmanager"
)

// Regions gives services that are not region-aware themselves a view over
// every region's EC2 backend, home region first.
type Regions struct {
	handler *ec2backend.Handler
}

// NewRegions returns a Regions over h.
func NewRegions(h *ec2backend.Handler) Regions { return Regions{handler: h} }

// Handler returns the underlying EC2 handler.
func (r Regions) Handler() *ec2backend.Handler { return r.handler }

// Any reports whether fn holds for some region's backend.
func (r Regions) Any(fn func(ec2backend.Backend) bool) bool {
	return slices.ContainsFunc(r.handler.RegionBackends(), fn)
}

// forARN returns the backend for the region named by arn, or the home backend.
func (r Regions) forARN(arn string) *ec2backend.InMemoryBackend {
	bk, _ := r.handler.BackendFor(common.ARNRegion(arn)).(*ec2backend.InMemoryBackend)

	return bk
}

// directConnectEC2ResolverAdapter adapts the EC2 backend to the
// directconnect.EC2GatewayResolver interface.
type directConnectEC2ResolverAdapter struct {
	regions Regions
}

func (a *directConnectEC2ResolverAdapter) ResolveVpnGateway(id string) bool {
	return a.regions.Any(func(b ec2backend.Backend) bool { return len(b.DescribeVpnGateways([]string{id})) > 0 })
}

func (a *directConnectEC2ResolverAdapter) ResolveTransitGateway(id string) bool {
	return a.regions.Any(func(b ec2backend.Backend) bool { return len(b.DescribeTransitGateways([]string{id})) > 0 })
}

func (a *directConnectEC2ResolverAdapter) VirtualGateways() []string {
	var ids []string

	for _, b := range a.regions.handler.RegionBackends() {
		for _, v := range b.DescribeVpnGateways(nil) {
			ids = append(ids, v.VpnGatewayID)
		}
	}

	return ids
}

// wireDirectConnectEC2 wires the Direct Connect backend to the EC2 backend
// -- see directConnectEC2ResolverAdapter.
func wireDirectConnectEC2(directconnectReg, ec2Reg service.Registerable) {
	directconnectH, ok := directconnectReg.(*directconnectbackend.Handler)
	if !ok {
		return
	}

	ec2H, ok := ec2Reg.(*ec2backend.Handler)
	if !ok {
		return
	}

	directconnectH.Backend.SetEC2GatewayResolver(&directConnectEC2ResolverAdapter{regions: NewRegions(ec2H)})
}

// arnResourceID extracts the trailing resource-id segment of an ARN's
// resource part (e.g. "arn:aws:ec2:us-east-1:123456789012:vpc/vpc-0123"
// -> "vpc-0123"), the shape every EC2/DirectConnect resource kind
// networkManagerEC2ResolverAdapter/networkManagerDirectConnectResolverAdapter
// look up by. A bare (non-ARN) id string passes through unchanged.
func arnResourceID(arnStr string) string {
	if _, after, ok := strings.CutLast(arnStr, "/"); ok {
		return after
	}

	return arnStr
}

// networkManagerEC2ResolverAdapter adapts the EC2 backend to the
// networkmanager.EC2Resolver interface.
type networkManagerEC2ResolverAdapter struct {
	regions Regions
}

func (a *networkManagerEC2ResolverAdapter) ResolveVpc(vpcArn string) bool {
	return len(a.regions.forARN(vpcArn).DescribeVpcs([]string{arnResourceID(vpcArn)})) > 0
}

func (a *networkManagerEC2ResolverAdapter) ResolveSubnet(subnetArn string) bool {
	return len(a.regions.forARN(subnetArn).DescribeSubnets([]string{arnResourceID(subnetArn)})) > 0
}

func (a *networkManagerEC2ResolverAdapter) ResolveCustomerGateway(customerGatewayArn string) bool {
	cgws, err := a.regions.forARN(customerGatewayArn).
		DescribeCustomerGateways([]string{arnResourceID(customerGatewayArn)})

	return err == nil && len(cgws) > 0
}

func (a *networkManagerEC2ResolverAdapter) ResolveTransitGateway(transitGatewayArn string) bool {
	bk := a.regions.forARN(transitGatewayArn)

	return len(bk.DescribeTransitGateways([]string{arnResourceID(transitGatewayArn)})) > 0
}

func (a *networkManagerEC2ResolverAdapter) ResolveVpnConnection(vpnConnectionArn string) bool {
	return len(a.regions.forARN(vpnConnectionArn).DescribeVpnConnections([]string{arnResourceID(vpnConnectionArn)})) > 0
}

func (a *networkManagerEC2ResolverAdapter) ResolveTransitGatewayConnectPeer(transitGatewayConnectPeerArn string) bool {
	bk := a.regions.forARN(transitGatewayConnectPeerArn)

	return len(bk.DescribeTransitGatewayConnectPeers([]string{arnResourceID(transitGatewayConnectPeerArn)})) > 0
}

func (a *networkManagerEC2ResolverAdapter) ResolveTransitGatewayRouteTable(transitGatewayRouteTableArn string) bool {
	bk := a.regions.forARN(transitGatewayRouteTableArn)

	return len(bk.DescribeTransitGatewayRouteTables([]string{arnResourceID(transitGatewayRouteTableArn)})) > 0
}

const tgwAttachmentAvailable = "available"

// attachmentTransitGateway returns the transit gateway owning an available VPC or peering attachment;
// for a peering it is the gateway on the side living in region.
func attachmentTransitGateway(backend *ec2backend.InMemoryBackend, id, region string) (string, bool) {
	if atts := backend.DescribeTransitGatewayVpcAttachments([]string{id}); len(atts) > 0 {
		return atts[0].TransitGatewayID, atts[0].State == tgwAttachmentAvailable
	}

	peers := backend.DescribeTransitGatewayPeeringAttachments([]string{id})
	if len(peers) == 0 || peers[0].State != tgwAttachmentAvailable {
		return "", false
	}

	if peers[0].AccepterRegion == region {
		return peers[0].AccepterTransitGatewayID, true
	}

	return peers[0].RequesterTransitGatewayID, true
}

// TransitGatewayPeerAttachment implements networkmanager.EC2PeeringResolver.
func (a *networkManagerEC2ResolverAdapter) TransitGatewayPeerAttachment(
	attachmentID, fromAttachmentArn string,
) (string, bool) {
	for _, b := range a.regions.handler.RegionBackends() {
		for _, p := range b.DescribeTransitGatewayPeeringAttachments([]string{attachmentID}) {
			if p.State != tgwAttachmentAvailable {
				continue
			}

			region, owner := p.AccepterRegion, p.AccepterOwnerID
			if common.ARNRegion(fromAttachmentArn) == p.AccepterRegion {
				region, owner = p.RequesterRegion, p.RequesterOwnerID
			}

			return "arn:aws:ec2:" + region + ":" + owner + ":transit-gateway-attachment/" + attachmentID, true
		}
	}

	return "", false
}

// VpcCidrBlocks implements networkmanager.EC2VpcCidrResolver.
func (a *networkManagerEC2ResolverAdapter) VpcCidrBlocks(vpcArn string) []string {
	vpcs := a.regions.forARN(vpcArn).DescribeVpcs([]string{arnResourceID(vpcArn)})
	out := make([]string, 0, len(vpcs))

	for _, v := range vpcs {
		out = append(out, v.CIDRBlock)
	}

	return out
}

// TransitGatewayContexts implements networkmanager.EC2ContextResolver: the available VPC attachments of the
// transit gateway, their VPCs, subnets, and the security groups of the attached VPCs.
func (a *networkManagerEC2ResolverAdapter) TransitGatewayContexts(
	transitGatewayArn string,
) []networkmanagerbackend.EC2ContextEntry {
	backend := a.regions.forARN(transitGatewayArn)
	region := common.ARNRegion(transitGatewayArn)
	tgwID := arnResourceID(transitGatewayArn)

	var out []networkmanagerbackend.EC2ContextEntry

	for _, att := range backend.DescribeTransitGatewayVpcAttachments(nil) {
		if att.TransitGatewayID != tgwID || att.State != tgwAttachmentAvailable {
			continue
		}

		out = append(out,
			networkmanagerbackend.EC2ContextEntry{
				ContextType: "Attachment", PublicID: att.TransitGatewayAttachmentID, Region: region,
				AttachmentType: "VPC",
			},
			networkmanagerbackend.EC2ContextEntry{ContextType: "ResourceId", PublicID: att.VpcID, Region: region},
		)

		for _, s := range backend.DescribeSubnets(att.SubnetIDs) {
			out = append(out, networkmanagerbackend.EC2ContextEntry{
				ContextType: "Subnet", PublicID: s.ID, Region: region, AvailabilityZone: s.AvailabilityZone,
			})
		}

		for _, sg := range backend.DescribeSecurityGroups(nil) {
			if sg.VPCID == att.VpcID {
				out = append(out, networkmanagerbackend.EC2ContextEntry{
					ContextType: "SegmentId", PublicID: sg.ID, Region: region, SegmentType: "SecurityGroup",
				})
			}
		}
	}

	return out
}

// TransitGatewayRouteTableForAttachment resolves a TGW VPC or peering attachment to
// the route table it is associated with, by scanning its owning transit
// gateway's route tables for an association naming this attachment --
// services/ec2 has no direct "route table for attachment" index, only the
// reverse (GetTransitGatewayRouteTableAssociations(routeTableID)).
func (a *networkManagerEC2ResolverAdapter) TransitGatewayRouteTableForAttachment(
	transitGatewayAttachmentArn string,
) (string, bool) {
	attachmentID := arnResourceID(transitGatewayAttachmentArn)
	backend := a.regions.forARN(transitGatewayAttachmentArn)

	tgwID, ok := attachmentTransitGateway(backend, attachmentID, common.ARNRegion(transitGatewayAttachmentArn))
	if !ok {
		return "", false
	}

	for _, rt := range backend.DescribeTransitGatewayRouteTables(nil) {
		if rt.TransitGatewayID != tgwID {
			continue
		}

		assocs, err := backend.GetTransitGatewayRouteTableAssociations(rt.RouteTableID)
		if err != nil {
			continue
		}

		for _, assoc := range assocs {
			if assoc.TransitGatewayAttachmentID == attachmentID {
				return rt.RouteTableID, true
			}
		}
	}

	return "", false
}

// CustomerGatewayArnsForTransitGateway answers networkmanager's
// DeregisterTransitGateway cascade from the EC2 VpnConnection table, which is
// where AssociateCustomerGateway's own doc says the linkage lives ("use the
// DescribeVpnConnections EC2 API and filter by transit-gateway-id") --
// CustomerGatewayAssociation itself carries no transit-gateway member.
func (a *networkManagerEC2ResolverAdapter) CustomerGatewayArnsForTransitGateway(
	transitGatewayArn string,
) []string {
	tgwID := arnResourceID(transitGatewayArn)
	backend := a.regions.forARN(transitGatewayArn)

	var out []string

	for _, vc := range backend.DescribeVpnConnections(nil) {
		if vc.TransitGatewayID != tgwID || vc.CustomerGatewayID == "" {
			continue
		}

		out = append(out, "arn:aws:ec2:"+backend.Region+":"+backend.AccountID+
			":customer-gateway/"+vc.CustomerGatewayID)
	}

	return out
}

func (a *networkManagerEC2ResolverAdapter) TransitGatewayRoutes(
	routeTableID string,
) []networkmanagerbackend.EC2TransitGatewayRoute {
	var routes []*ec2backend.TransitGatewayRoute

	for _, b := range a.regions.handler.RegionBackends() {
		if found, err := b.SearchTransitGatewayRoutes(routeTableID, nil); err == nil {
			routes = found

			break
		}
	}

	out := make([]networkmanagerbackend.EC2TransitGatewayRoute, 0, len(routes))

	for _, r := range routes {
		out = append(out, networkmanagerbackend.EC2TransitGatewayRoute{
			DestinationCIDRBlock: r.DestinationCidrBlock,
			State:                r.State,
			AttachmentID:         r.TransitGatewayAttachmentID,
		})
	}

	return out
}

// wireNetworkManagerEC2 wires the Network Manager backend to the EC2
// backend -- see networkManagerEC2ResolverAdapter. Validates
// CustomerGatewayArn/TransitGatewayArn/TransitGatewayConnectPeerArn/VpcArn/
// SubnetArns/VpnConnectionArn/TransitGatewayRouteTableArn against real EC2
// state instead of accepting any string, and lets StartRouteAnalysis walk
// real EC2 Transit Gateway route-table state.
func wireNetworkManagerEC2(networkmanagerReg, ec2Reg service.Registerable) {
	networkmanagerH, ok := networkmanagerReg.(*networkmanagerbackend.Handler)
	if !ok {
		return
	}

	ec2H, ok := ec2Reg.(*ec2backend.Handler)
	if !ok {
		return
	}

	networkmanagerH.Backend.SetEC2Resolver(&networkManagerEC2ResolverAdapter{regions: NewRegions(ec2H)})
}

// networkManagerDirectConnectResolverAdapter adapts the DirectConnect
// backend to the networkmanager.DirectConnectResolver interface.
type networkManagerDirectConnectResolverAdapter struct {
	backend *directconnectbackend.InMemoryBackend
}

func (a *networkManagerDirectConnectResolverAdapter) ResolveDirectConnectGateway(
	directConnectGatewayArn string,
) bool {
	return len(a.backend.DescribeDirectConnectGateways(arnResourceID(directConnectGatewayArn))) > 0
}

// wireNetworkManagerDirectConnect wires the Network Manager backend to the
// DirectConnect backend -- see networkManagerDirectConnectResolverAdapter.
// Validates DirectConnectGatewayArn against real DirectConnect state
// instead of accepting any string.
func wireNetworkManagerDirectConnect(networkmanagerReg, directconnectReg service.Registerable) {
	networkmanagerH, ok := networkmanagerReg.(*networkmanagerbackend.Handler)
	if !ok {
		return
	}

	directconnectH, ok := directconnectReg.(*directconnectbackend.Handler)
	if !ok {
		return
	}

	networkmanagerH.Backend.SetDirectConnectResolver(
		&networkManagerDirectConnectResolverAdapter{backend: directconnectH.Backend},
	)
}

// elbEC2ResolverAdapter adapts the EC2 backend to the elb.EC2Resolver interface.
type elbEC2ResolverAdapter struct {
	regions Regions
}

func (a *elbEC2ResolverAdapter) SecurityGroupExists(id string) bool {
	return a.regions.Any(func(b ec2backend.Backend) bool { return len(b.DescribeSecurityGroups([]string{id})) > 0 })
}

func (a *elbEC2ResolverAdapter) SubnetExists(id string) bool {
	return a.regions.Any(func(b ec2backend.Backend) bool { return len(b.DescribeSubnets([]string{id})) > 0 })
}

func (a *elbEC2ResolverAdapter) InstanceExists(id string) bool {
	return a.regions.Any(func(b ec2backend.Backend) bool { return len(b.DescribeInstances([]string{id}, "")) > 0 })
}

func (a *elbEC2ResolverAdapter) InstanceStateName(id string) (string, bool) {
	var (
		name  string
		found bool
	)

	a.regions.Any(func(b ec2backend.Backend) bool {
		if insts := b.DescribeInstances([]string{id}, ""); len(insts) > 0 {
			name, found = insts[0].State.Name, true
		}

		return found
	})

	return name, found
}

func (a *elbEC2ResolverAdapter) subnet(id string) *ec2backend.Subnet {
	for _, b := range a.regions.handler.RegionBackends() {
		if subnets := b.DescribeSubnets([]string{id}); len(subnets) > 0 {
			return subnets[0]
		}
	}

	return nil
}

func (a *elbEC2ResolverAdapter) subnetIn(region, id string) *ec2backend.Subnet {
	if subnets := a.regions.handler.BackendFor(region).DescribeSubnets([]string{id}); len(subnets) > 0 {
		return subnets[0]
	}

	return nil
}

func (a *elbEC2ResolverAdapter) SubnetVPCIn(region, id string) string {
	if sn := a.subnetIn(region, id); sn != nil {
		return sn.VPCID
	}

	return ""
}

func (a *elbEC2ResolverAdapter) SubnetAZIn(region, id string) string {
	if sn := a.subnetIn(region, id); sn != nil {
		return sn.AvailabilityZone
	}

	return ""
}

func (a *elbEC2ResolverAdapter) SubnetVPC(id string) string {
	if sn := a.subnet(id); sn != nil {
		return sn.VPCID
	}

	return ""
}

func (a *elbEC2ResolverAdapter) SubnetAZ(id string) string {
	if sn := a.subnet(id); sn != nil {
		return sn.AvailabilityZone
	}

	return ""
}

// elbCertificateResolverAdapter adapts the ACM and IAM backends to the
// elb.CertificateResolver interface. AWS accepts either an ACM or an IAM
// server-certificate ARN for SSLCertificateId (see elb.CertificateResolver's
// doc comment), so both are consulted; either backend may be nil if that
// service isn't registered.
type elbCertificateResolverAdapter struct {
	acmBackend *acmbackend.InMemoryBackend
	iamBackend *iambackend.InMemoryBackend
}

// elbResolverServerCertMatches walks every page of IAM server certificates
// looking for certARN, since ListServerCertificates now paginates.
func elbResolverServerCertMatches(b *iambackend.InMemoryBackend, certARN string) bool {
	marker := ""
	for {
		p, err := b.ListServerCertificates("", marker, 0)
		if err != nil {
			return false
		}

		for _, c := range p.Data {
			if c.Arn == certARN {
				return true
			}
		}

		if p.Next == "" {
			return false
		}

		marker = p.Next
	}
}

func (a *elbCertificateResolverAdapter) ResolveCertificate(ctx context.Context, certARN string) bool {
	if a.acmBackend != nil {
		if _, err := a.acmBackend.DescribeCertificate(ctx, certARN); err == nil {
			return true
		}
	}

	if a.iamBackend != nil && elbResolverServerCertMatches(a.iamBackend, certARN) {
		return true
	}

	return false
}

// wireELBCrossService wires the Classic ELB backend to EC2 (SecurityGroups/
// Subnets existence) and ACM/IAM (SSLCertificateId existence) -- see
// elb.EC2Resolver/elb.CertificateResolver's doc comments.
func wireELBCrossService(elbReg, ec2Reg, acmReg, iamReg service.Registerable) {
	elbH, ok := elbReg.(*elbbackend.Handler)
	if !ok {
		return
	}

	elbBk, bkOk := elbH.Backend.(*elbbackend.InMemoryBackend)
	if !bkOk {
		return
	}

	if ec2H, ec2Ok := ec2Reg.(*ec2backend.Handler); ec2Ok {
		elbBk.SetEC2Resolver(&elbEC2ResolverAdapter{regions: NewRegions(ec2H)})
	}

	var acmBk *acmbackend.InMemoryBackend
	if acmH, acmOk := acmReg.(*acmbackend.Handler); acmOk {
		acmBk = acmH.Backend
	}

	var iamBk *iambackend.InMemoryBackend
	if iamH, iamOk := iamReg.(*iambackend.Handler); iamOk {
		iamBk, _ = iamH.Backend.(*iambackend.InMemoryBackend)
	}

	if acmBk != nil || iamBk != nil {
		elbBk.SetCertificateResolver(&elbCertificateResolverAdapter{acmBackend: acmBk, iamBackend: iamBk})
	}
}

// elbv2CertificateResolverAdapter adapts the ACM and IAM backends to the
// elbv2.CertificateResolver interface. elbv2 backend methods take no
// context.Context, so the caller account is read from the load balancer or
// listener ARN being modified.
type elbv2CertificateResolverAdapter struct {
	acmBackend *acmbackend.InMemoryBackend
	iamBackend *iambackend.InMemoryBackend
}

const arnAccountParts = 6

// arnAccountContext carries the account segment of arnStr as the ACM caller account.
func arnAccountContext(arnStr string) context.Context {
	parts := strings.SplitN(arnStr, ":", arnAccountParts)
	if len(parts) < arnAccountParts || parts[4] == "" {
		return context.Background()
	}

	return awsmeta.Set(context.Background(), &awsmeta.Metadata{Account: parts[4]})
}

func (a *elbv2CertificateResolverAdapter) ResolveCertificate(ownerARN, certARN string) bool {
	if a.acmBackend != nil {
		if _, err := a.acmBackend.DescribeCertificate(arnAccountContext(ownerARN), certARN); err == nil {
			return true
		}
	}

	if a.iamBackend != nil && elbResolverServerCertMatches(a.iamBackend, certARN) {
		return true
	}

	return false
}

func (a *elbv2CertificateResolverAdapter) AddInUseBy(certARN, resourceARN string) {
	if a.acmBackend != nil {
		a.acmBackend.AddInUseBy(arnAccountContext(resourceARN), certARN, resourceARN)
	}
}

func (a *elbv2CertificateResolverAdapter) RemoveInUseBy(certARN, resourceARN string) {
	if a.acmBackend != nil {
		a.acmBackend.RemoveInUseBy(arnAccountContext(resourceARN), certARN, resourceARN)
	}
}

// wireELBv2CrossService wires the ELBv2 backend to EC2 (SecurityGroups/Subnets
// existence, CreateLoadBalancer) and ACM/IAM (CertificateArn existence and
// InUseBy usage reporting on listener certificate attach/detach) -- see
// elbv2.EC2Resolver/elbv2.CertificateResolver's doc comments.
func wireELBv2CrossService(elbv2Reg, ec2Reg, acmReg, iamReg service.Registerable) {
	elbv2H, ok := elbv2Reg.(*elbv2backend.Handler)
	if !ok {
		return
	}

	elbv2Bk, bkOk := elbv2H.Backend.(*elbv2backend.InMemoryBackend)
	if !bkOk {
		return
	}

	if ec2H, ec2Ok := ec2Reg.(*ec2backend.Handler); ec2Ok {
		elbv2Bk.SetEC2Resolver(&elbEC2ResolverAdapter{regions: NewRegions(ec2H)})
	}

	var acmBk *acmbackend.InMemoryBackend
	if acmH, acmOk := acmReg.(*acmbackend.Handler); acmOk {
		acmBk = acmH.Backend
	}

	var iamBk *iambackend.InMemoryBackend
	if iamH, iamOk := iamReg.(*iambackend.Handler); iamOk {
		iamBk, _ = iamH.Backend.(*iambackend.InMemoryBackend)
	}

	if acmBk != nil || iamBk != nil {
		elbv2Bk.SetCertificateResolver(&elbv2CertificateResolverAdapter{acmBackend: acmBk, iamBackend: iamBk})
	}
}

// efsEC2ResolverAdapter adapts the EC2 backend to the efs.EC2Resolver interface.
type efsEC2ResolverAdapter struct {
	regions Regions
}

func (a *efsEC2ResolverAdapter) subnet(id string) *ec2backend.Subnet {
	for _, b := range a.regions.handler.RegionBackends() {
		if subnets := b.DescribeSubnets([]string{id}); len(subnets) > 0 {
			return subnets[0]
		}
	}

	return nil
}

func (a *efsEC2ResolverAdapter) SubnetExists(id string) bool { return a.subnet(id) != nil }

func (a *efsEC2ResolverAdapter) SubnetVPC(id string) string {
	if sn := a.subnet(id); sn != nil {
		return sn.VPCID
	}

	return ""
}

func (a *efsEC2ResolverAdapter) SubnetAZ(id string) string {
	if sn := a.subnet(id); sn != nil {
		return sn.AvailabilityZone
	}

	return ""
}

// subnetReservedAddresses is the count of addresses AWS reserves in every subnet.
const subnetReservedAddresses = 5

func (a *efsEC2ResolverAdapter) SubnetFreeAddresses(id string) int {
	sn := a.subnet(id)
	if sn == nil {
		return -1
	}

	prefix, err := netip.ParsePrefix(sn.CIDRBlock)
	if err != nil || !prefix.Addr().Is4() {
		return -1
	}

	usable := 1<<(prefix.Addr().BitLen()-prefix.Bits()) - subnetReservedAddresses

	for _, rb := range a.regions.handler.RegionBackends() {
		b, isMem := rb.(*ec2backend.InMemoryBackend)
		if isMem && len(b.DescribeSubnets([]string{id})) > 0 {
			return max(usable-b.SubnetAddressesInUse(id), 0)
		}
	}

	return -1
}

// inspector2AMIAdapter lets Inspector2 on-demand scans resolve AMIs from EC2.
type inspector2AMIAdapter struct {
	regions Regions
}

func (a *inspector2AMIAdapter) LookupAMI(region, imageID string) (inspector2backend.AMIInfo, bool) {
	bk, ok := a.regions.handler.BackendFor(region).(*ec2backend.InMemoryBackend)
	if !ok {
		return inspector2backend.AMIInfo{}, false
	}

	for _, img := range bk.DescribeImages() {
		if img.ImageID == imageID {
			return inspector2backend.AMIInfo{Platform: img.Platform}, true
		}
	}

	return inspector2backend.AMIInfo{}, false
}

// inspector2ImageFindings serves EC2 GetImageFindings from Inspector2's AMI findings.
type inspector2ImageFindings struct {
	inspector *inspector2backend.Handler
}

func (a *inspector2ImageFindings) ImageFindings(region, imageID string) ([]ec2backend.ImageFindingRecord, bool) {
	bk, ok := a.inspector.BackendFor(region).(*inspector2backend.InMemoryBackend)
	if !ok {
		return nil, false
	}

	found, scanned := bk.ImageFindings(imageID)
	out := make([]ec2backend.ImageFindingRecord, 0, len(found))

	for _, f := range found {
		rec := ec2backend.ImageFindingRecord{
			FirstObservedAt: f.Finding.FirstObservedAt,
			UpdatedAt:       f.Finding.UpdatedAt,
			Title:           f.Finding.Title,
			SeverityLabel:   strings.ToLower(f.Finding.Severity.Label),
			SnapshotID:      f.SnapshotID,
			Score:           f.Finding.Severity.Score,
			FixAvailable:    f.Finding.FixAvailable == "YES",
		}

		if d := f.Finding.PackageVulnerabilityDetails; d != nil {
			for _, p := range d.VulnerablePackages {
				if p.FilePath != "" {
					rec.Paths = append(rec.Paths, p.FilePath)
				}
			}
		}

		out = append(out, rec)
	}

	return out, scanned
}

// wireInspector2AMIResolver wires Inspector2 on-demand scans to the EC2 AMI catalogue.
func wireInspector2AMIResolver(inspectorReg, ec2Reg service.Registerable) {
	inspectorH, ok := inspectorReg.(*inspector2backend.Handler)
	if !ok {
		return
	}

	ec2H, ok := ec2Reg.(*ec2backend.Handler)
	if !ok {
		return
	}

	adapter := &inspector2AMIAdapter{regions: NewRegions(ec2H)}
	ec2H.SetImageFindingsProvider(&inspector2ImageFindings{inspector: inspectorH})

	for _, b := range inspectorH.RegionBackends() {
		if bk, isMem := b.(*inspector2backend.InMemoryBackend); isMem {
			bk.SetAMIResolver(adapter)
		}
	}
}

// wireEFSCrossService wires the EFS backend to EC2 so CreateMountTarget
// validates its SubnetId against real EC2 state and enforces the
// documented "one VPC, one mount target per Availability Zone" placement
// rule -- see efs.EC2Resolver's doc comment.
func wireEFSCrossService(efsReg, ec2Reg service.Registerable) {
	efsH, ok := efsReg.(*efsbackend.Handler)
	if !ok {
		return
	}

	ec2H, ok := ec2Reg.(*ec2backend.Handler)
	if !ok {
		return
	}

	efsH.Backend.SetEC2Resolver(&efsEC2ResolverAdapter{regions: NewRegions(ec2H)})
}
