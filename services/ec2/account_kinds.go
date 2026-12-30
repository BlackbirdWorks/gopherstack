package ec2

import (
	"strings"
	"sync"
)

const (
	prefixVPC      = "vpc-"
	prefixSubnet   = "subnet-"
	prefixSG       = "sg-"
	prefixENI      = "eni-"
	prefixEIP      = "eipalloc-"
	prefixLT       = "lt-"
	prefixRTB      = "rtb-"
	prefixIGW      = "igw-"
	prefixACL      = "acl-"
	prefixNAT      = "nat-"
	prefixEIGW     = "eigw-"
	prefixVPCE     = "vpce-"
	prefixVPCES    = "vpce-svc-"
	prefixPCX      = "pcx-"
	prefixTGW      = "tgw-"
	prefixTGWAtt   = "tgw-attach-"
	prefixTGWRtb   = "tgw-rtb-"
	prefixTGWPtb   = "tgw-ptb-"
	prefixTGWMc    = "tgw-mcast-domain-"
	prefixTGWMet   = "tgw-metering-policy-"
	prefixTGWAnn   = "tgw-rtb-ann-"
	prefixTGWCP    = "tgw-connect-peer-"
	prefixCGW      = "cgw-"
	prefixVGW      = "vgw-"
	prefixVPN      = "vpn-"
	prefixDHCP     = "dopt-"
	prefixPL       = "pl-"
	prefixFL       = "fl-"
	prefixNIP      = "nip-"
	prefixNIA      = "nia-"
	prefixNIAS     = "nias-"
	prefixNIASA    = "niasa-"
	prefixCR       = "cr-"
	prefixCRF      = "crf-"
	prefixFleet    = "fleet-"
	prefixSFR      = "sfr-"
	prefixSIR      = "sir-"
	prefixHost     = "h-"
	prefixCAGW     = "cagw-"
	prefixTMF      = "tmf-"
	prefixTMFR     = "tmfr-"
	prefixTMT      = "tmt-"
	prefixTMS      = "tms-"
	prefixCVPN     = "cvpn-endpoint-"
	prefixIPAM     = "ipam-"
	prefixIPAMP    = "ipam-pool-"
	prefixIPAMS    = "ipam-scope-"
	prefixIPAMRD   = "ipam-res-disco-"
	prefixIPAMPo   = "ipam-policy-"
	prefixIPAMRs   = "ipam-prefix-list-resolver-"
	prefixIPAMRT   = "ipam-prefix-list-resolver-target-"
	prefixIPAMVT   = "ipam-ext-res-verification-token-"
	prefixLGWRtb   = "lgw-rtb-"
	prefixLGWVif   = "lgw-vif-"
	prefixLGWVig   = "lgw-vif-grp-"
	prefixSecNet   = "secnet-"
	prefixSecSub   = "secsubnet-"
	prefixSecACL   = "secnacl-"
	prefixVAE      = "vae-"
	prefixVAGR     = "vagr-"
	prefixVAI      = "vai-"
	prefixVATP     = "vatp-"
	prefixRS       = "rs-"
	prefixRSE      = "rse-"
	prefixRSP      = "rsp-"
	prefixIEW      = "iew-"
	prefixEICE     = "eice-"
	prefixVENG     = "veng-"
	prefixVPCEC    = "vpc-ec-"
	prefixVPCBPA   = "vpcbpa-exclusion-"
	prefixVPNC     = "vpnc-"
	prefixAFI      = "afi-"
	prefixAGFI     = "agfi-"
	prefixCoipPool = "ipv4pool-coip-"
	prefixV4Pool   = "ipv4pool-ec2-"
	prefixImpInst  = "import-i-"
	prefixImpVol   = "import-vol-"
	prefixImpAMI   = "import-ami-"
	prefixImpSnap  = "import-snap-"
	prefixExpInst  = "export-i-"
	prefixImgRpt   = "imgusgrpt-"
	prefixReplVol  = "replacevol-"
	prefixMacTask  = "macmodtask-"
	prefixCMDE     = "cmde-"
	prefixMetCat   = "metcat-"
	prefixFCAP     = "fcap-"
	prefixASC      = "asc-"
	prefixRSL      = "rsl-"
	prefixSCI      = "sci-"
	prefixHR       = "hr-"
	prefixCB       = "cb-"
	prefixRI       = "r-"

	keyNamePrefix = "keyname/"
	ltNamePrefix  = "ltname/"
	pgNamePrefix  = "pgname/"
)

// scopedKinds maps an ID prefix to the not-found code another account sees. Longer prefixes come first.
// Instances and volumes keep their OwnerID fields; snapshots and AMIs keep their sharing semantics.
//
//nolint:gochecknoglobals // static lookup table
var scopedKinds = []struct {
	prefix string
	code   string
}{
	{prefixVPCEC, ErrVpcEncryptionControlNotFound.Error()},
	{prefixVPCBPA, ErrVpcBlockPublicAccessExclusionNotFound.Error()},
	{prefixVPNC, ErrVpnConcentratorNotFound.Error()},
	{prefixAGFI, ErrFpgaImageNotFound.Error()},
	{prefixAFI, ErrFpgaImageNotFound.Error()},
	{prefixCoipPool, ErrCoipPoolNotFound.Error()},
	{prefixV4Pool, ErrIpv4PoolNotFound.Error()},
	{prefixImpInst, ErrConversionTaskNotFound.Error()},
	{prefixImpVol, ErrConversionTaskNotFound.Error()},
	{prefixImpAMI, ErrImportTaskNotFound.Error()},
	{prefixImpSnap, ErrImportTaskNotFound.Error()},
	{prefixExpInst, ErrExportTaskNotFound.Error()},
	{prefixImgRpt, ErrUsageReportNotFound.Error()},
	{prefixReplVol, ErrReplaceRootTaskNotFound.Error()},
	{prefixMacTask, "InvalidMacModificationTaskId.NotFound"},
	{prefixCMDE, ErrCapacityManagerDataExportNotFound.Error()},
	{prefixMetCat, ErrMetricCategoryNotFound.Error()},
	{prefixFCAP, ErrFcaPolicyNotFound.Error()},
	{prefixASC, ErrApplicationStatusCheckNotFound.Error()},
	{prefixRSL, ErrReservedInstancesListingNotFound.Error()},
	{prefixSCI, ErrScheduledInstanceNotFound.Error()},
	{prefixHR, ErrHostReservationNotFound.Error()},
	{prefixCB, "InvalidCapacityBlockId.NotFound"},
	{prefixRI, ErrReservedInstancesNotFound.Error()},
	{prefixIPAMRT, "InvalidIpamPrefixListResolverTargetId.NotFound"},
	{prefixIPAMRs, "InvalidIpamPrefixListResolverId.NotFound"},
	{prefixIPAMVT, "InvalidIpamExternalResourceVerificationTokenId.NotFound"},
	{prefixIPAMRD, "InvalidIpamResourceDiscoveryId.NotFound"},
	{prefixIPAMPo, "InvalidIpamPolicyId.NotFound"},
	{prefixIPAMP, "InvalidIpamPoolId.NotFound"},
	{prefixIPAMS, "InvalidIpamScopeId.NotFound"},
	{prefixIPAM, "InvalidIpamId.NotFound"},
	{prefixTGWMet, "InvalidTransitGatewayMeteringPolicyId.NotFound"},
	{prefixTGWMc, "InvalidTransitGatewayMulticastDomainId.NotFound"},
	{prefixTGWAnn, "InvalidTransitGatewayRouteTableAnnouncementId.NotFound"},
	{prefixTGWCP, "InvalidTransitGatewayConnectPeerId.NotFound"},
	{prefixTGWAtt, "InvalidTransitGatewayAttachmentID.NotFound"},
	{prefixTGWRtb, "InvalidTransitGatewayRouteTableId.NotFound"},
	{prefixTGWPtb, "InvalidTransitGatewayPolicyTableId.NotFound"},
	{prefixTGW, "InvalidTransitGatewayID.NotFound"},
	{prefixVPCES, "InvalidVpcEndpointServiceId.NotFound"},
	{prefixVPCE, "InvalidVpcEndpointId.NotFound"},
	{prefixLGWVig, "InvalidLocalGatewayVirtualInterfaceGroupID.NotFound"},
	{prefixLGWVif, "InvalidLocalGatewayVirtualInterfaceID.NotFound"},
	{prefixLGWRtb, "InvalidLocalGatewayRouteTableID.NotFound"},
	{prefixNIASA, "InvalidNetworkInsightsAccessScopeAnalysisId.NotFound"},
	{prefixNIAS, "InvalidNetworkInsightsAccessScopeId.NotFound"},
	{prefixNIA, "InvalidNetworkInsightsAnalysisId.NotFound"},
	{prefixNIP, "InvalidNetworkInsightsPathId.NotFound"},
	{prefixTMFR, "InvalidTrafficMirrorFilterRuleId.NotFound"},
	{prefixTMF, "InvalidTrafficMirrorFilterId.NotFound"},
	{prefixTMT, "InvalidTrafficMirrorTargetId.NotFound"},
	{prefixTMS, "InvalidTrafficMirrorSessionId.NotFound"},
	{prefixCVPN, "InvalidClientVpnEndpointId.NotFound"},
	{prefixSecNet, "InvalidSecondaryNetworkID.NotFound"},
	{prefixSecSub, "InvalidSecondarySubnetID.NotFound"},
	{prefixSecACL, "InvalidSecondaryNetworkAclID.NotFound"},
	{prefixVAE, "InvalidVerifiedAccessEndpointId.NotFound"},
	{prefixVAGR, "InvalidVerifiedAccessGroupId.NotFound"},
	{prefixVAI, "InvalidVerifiedAccessInstanceId.NotFound"},
	{prefixVATP, "InvalidVerifiedAccessTrustProviderId.NotFound"},
	{prefixRSE, "InvalidRouteServerEndpointId.NotFound"},
	{prefixRSP, "InvalidRouteServerPeerId.NotFound"},
	{prefixRS, "InvalidRouteServerId.NotFound"},
	{prefixVENG, "InvalidVirtualEdgeNetworkGatewayID.NotFound"},
	{prefixVPC, "InvalidVpcID.NotFound"},
	{prefixSubnet, "InvalidSubnetID.NotFound"},
	{prefixSG, "InvalidGroup.NotFound"},
	{keyPairIDPrefix, ErrKeyPairNotFound.Error()},
	{prefixENI, "InvalidNetworkInterfaceID.NotFound"},
	{prefixEIP, "InvalidAllocationID.NotFound"},
	{prefixLT, "InvalidLaunchTemplateId.NotFound"},
	{prefixRTB, "InvalidRouteTableID.NotFound"},
	{prefixIGW, "InvalidInternetGatewayID.NotFound"},
	{prefixACL, "InvalidNetworkAclID.NotFound"},
	{prefixNAT, "InvalidNatGatewayID.NotFound"},
	{prefixEIGW, "InvalidEgressOnlyInternetGatewayID.NotFound"},
	{prefixPCX, "InvalidVpcPeeringConnectionID.NotFound"},
	{prefixCGW, "InvalidCustomerGatewayID.NotFound"},
	{prefixVGW, "InvalidVpnGatewayID.NotFound"},
	{prefixVPN, "InvalidVpnConnectionID.NotFound"},
	{prefixDHCP, "InvalidDhcpOptionsID.NotFound"},
	{prefixPL, "InvalidPrefixListID.NotFound"},
	{prefixFL, "InvalidFlowLogId.NotFound"},
	{prefixCRF, ErrCapacityReservationFleetNotFound.Error()},
	{prefixCR, ErrCapacityReservationNotFound.Error()},
	{prefixFleet, "InvalidFleetId.NotFound"},
	{prefixSFR, "InvalidSpotFleetRequestId.NotFound"},
	{prefixSIR, "InvalidSpotInstanceRequestID.NotFound"},
	{prefixHost, "InvalidHostID.NotFound"},
	{prefixCAGW, "InvalidCarrierGatewayId.NotFound"},
	{prefixIEW, ErrInstanceEventWindowNotFound.Error()},
	{prefixEICE, "InvalidInstanceConnectEndpointId.NotFound"},
}

func scopedCodeFor(v string) (string, bool) {
	for _, k := range scopedKinds {
		if strings.HasPrefix(v, k.prefix) {
			return k.code, true
		}
	}

	return "", false
}

// scopedCreatesSpec lists, per creating action, the scoped ID prefixes (or key, launch-template and
// placement-group name refs) the action mints for its caller.
const scopedCreatesSpec = `AllocateAddress eipalloc-
CopyFpgaImage afi- agfi-
CreateApplicationStatusCheck asc-
CreateCapacityManagerDataExport cmde-
CreateCoipPool ipv4pool-coip-
CreateDelegateMacVolumeOwnershipTask macmodtask-
CreateFpgaImage afi- agfi-
CreateImageUsageReport imgusgrpt-
CreateInstanceExportTask export-i-
CreateMacSystemIntegrityProtectionModificationTask macmodtask-
CreateMetricCategory metcat-
CreateNetworkingFlexCostAllocationPolicy fcap-
CreatePublicIpv4Pool ipv4pool-ec2-
CreateReplaceRootVolumeTask replacevol-
CreateReservedInstancesListing rsl-
CreateVpcBlockPublicAccessExclusion vpcbpa-exclusion-
CreateVpcEncryptionControl vpc-ec-
CreateVpnConcentrator vpnc-
ImportImage import-ami-
ImportInstance import-i-
ImportSnapshot import-snap-
ImportVolume import-vol-
PurchaseCapacityBlock cr- cb-
PurchaseHostReservation hr-
PurchaseReservedInstancesOffering r-
PurchaseScheduledInstances sci-
AllocateHosts h-
CreateCapacityReservation cr-
CreateCapacityReservationBySplitting cr-
CreateCapacityReservationFleet crf- cr-
CreateCarrierGateway cagw-
CreateClientVpnEndpoint cvpn-endpoint-
CreateCustomerGateway cgw-
CreateDefaultSubnet subnet-
CreateDefaultVpc vpc- subnet- igw- rtb- sg- acl-
CreateDhcpOptions dopt-
CreateEgressOnlyInternetGateway eigw-
CreateFleet fleet-
CreateFlowLogs fl-
CreateInstanceConnectEndpoint eice-
CreateInstanceEventWindow iew-
CreateInternetGateway igw-
CreateIpam ipam- ipam-scope-
CreateIpamExternalResourceVerificationToken ipam-ext-res-verification-token-
CreateIpamPolicy ipam-policy-
CreateIpamPool ipam-pool-
CreateIpamPrefixListResolver ipam-prefix-list-resolver-
CreateIpamPrefixListResolverTarget ipam-prefix-list-resolver-target-
CreateIpamResourceDiscovery ipam-res-disco-
CreateIpamScope ipam-scope-
CreateKeyPair key-
CreateLaunchTemplate lt-
CreateLocalGatewayRouteTable lgw-rtb-
CreateLocalGatewayVirtualInterface lgw-vif-
CreateLocalGatewayVirtualInterfaceGroup lgw-vif-grp-
CreateManagedPrefixList pl-
CreateNatGateway nat- eni-
CreateNetworkAcl acl-
CreateNetworkInsightsAccessScope nias-
CreateNetworkInsightsPath nip-
CreateNetworkInterface eni-
CreatePlacementGroup pgname/
CreateRouteServer rs-
CreateRouteServerEndpoint rse-
CreateRouteServerPeer rsp-
CreateRouteTable rtb-
CreateSecondaryNetwork secnet-
CreateSecondaryNetworkAcl secnacl-
CreateSecondarySubnet secsubnet-
CreateSecurityGroup sg-
CreateSubnet subnet-
CreateTrafficMirrorFilter tmf-
CreateTrafficMirrorFilterRule tmfr-
CreateTrafficMirrorSession tms-
CreateTrafficMirrorTarget tmt-
CreateTransitGateway tgw-
CreateTransitGatewayConnect tgw-attach-
CreateTransitGatewayConnectPeer tgw-connect-peer-
CreateTransitGatewayMeteringPolicy tgw-metering-policy-
CreateTransitGatewayMulticastDomain tgw-mcast-domain-
CreateTransitGatewayNetworkFunctionAttachment tgw-attach-
CreateTransitGatewayPeeringAttachment tgw-attach-
CreateTransitGatewayPolicyTable tgw-ptb-
CreateTransitGatewayRouteTable tgw-rtb-
CreateTransitGatewayRouteTableAnnouncement tgw-rtb-ann-
CreateTransitGatewayVpcAttachment tgw-attach-
CreateVerifiedAccessEndpoint vae-
CreateVerifiedAccessGroup vagr-
CreateVerifiedAccessInstance vai-
CreateVerifiedAccessTrustProvider vatp-
CreateVirtualEdgeNetworkGateway veng-
CreateVpc vpc- rtb- sg- acl-
CreateVpcEndpoint vpce-
CreateVpcEndpointServiceConfiguration vpce-svc-
CreateVpcPeeringConnection pcx-
CreateVpnConnection vpn-
CreateVpnGateway vgw-
ImportKeyPair key-
RequestSpotFleet sfr-
RequestSpotInstances sir-
RunInstances eni-
StartNetworkInsightsAccessScopeAnalysis niasa-
StartNetworkInsightsAnalysis nia-`

// scopedCreates parses scopedCreatesSpec once.
//
//nolint:gochecknoglobals // parsed static table
var scopedCreates = sync.OnceValue(func() map[string][]string {
	out := map[string][]string{}

	for line := range strings.SplitSeq(scopedCreatesSpec, "\n") {
		if f := strings.Fields(line); len(f) > 1 {
			out[f[0]] = f[1:]
		}
	}

	return out
})

const (
	reasonChild   = "child record: the request names a scoped parent id and the dispatch check guards it"
	reasonOwnerID = "owned through the OwnerID field set in the creating lock"
	reasonSharing = "owned through the snapshot/AMI sharing model"
	reasonTask    = "task, report or account setting record with no scoped id kind; visible to every account"
	reasonGap     = "no scoped id kind yet; visible to every account"
)

// unscopedCreatesSpec lists the creating actions that mint no scoped id, grouped by reason. Entries under
// reasonTask or reasonGap are the unscoped surface named in PARITY.md items_still_open.
const unscopedCreatesSpec = `reasonOwnerID CreateVolume CopyVolumes
reasonSharing CreateSnapshot CreateSnapshots CopySnapshot CopyImage RegisterImage CreateImage
reasonChild CreateTransitGatewayRoute CreateNetworkAclEntry CreateRoute CreateTags
reasonChild CreateVpnConnectionRoute CreateClientVpnRoute
reasonChild ImportClientVpnClientCertificateRevocationList CreateLaunchTemplateVersion
reasonChild CreateSubnetCidrReservation CreateNetworkInterfacePermission
reasonChild CreateVpcEndpointConnectionNotification CreateTransitGatewayPolicyTableEntry
reasonChild CreateTransitGatewayPrefixListReference CreateTransitGatewayMeteringPolicyEntry
reasonChild CreateLocalGatewayRoute CreateLocalGatewayRouteTableVpcAssociation
reasonChild CreateLocalGatewayRouteTableVirtualInterfaceGroupAssociation
reasonChild CreateSecondaryNetworkAclEntries CreateSecondaryNetworkAclAssociation
reasonChild CreateVirtualEdgeNetworkGatewayRoutes CreateVirtualEdgeNetworkGatewayRouteTable
reasonChild CreateVirtualEdgeNetworkGatewayRouteTableAssociation
reasonChild CreateVirtualEdgeNetworkGatewayAllowedAdvertisement
reasonChild CreateVirtualEdgeNetworkRouteServerPeer CreateIpamInternetRegistryAssociation
reasonChild CreateIpamRoutingPolicyRegistration AllocateIpamPoolCidr ProvisionIpamPoolCidr
reasonChild CreateCapacityReservationDateChangeQuote CreateCapacityReservationCancellationQuote
reasonChild CreateInterruptibleCapacityReservationAllocation
reasonChild RegisterTransitGatewayMulticastGroupMembers RegisterTransitGatewayMulticastGroupSources
reasonChild CreateCoipCidr ProvisionPublicIpv4PoolCidr ProvisionIpamByoasn
reasonChild PurchaseCapacityBlockExtension RunScheduledInstances
reasonSharing CreateRestoreImageTask CreateStoreImageTask
reasonTask CreateSpotDatafeedSubscription RegisterInstanceEventNotificationAttributes ProvisionByoipCidr`

// unscopedCreates parses unscopedCreatesSpec once, mapping action to reason.
//
//nolint:gochecknoglobals // parsed static table
var unscopedCreates = sync.OnceValue(func() map[string]string {
	reasons := map[string]string{
		"reasonOwnerID": reasonOwnerID, "reasonSharing": reasonSharing, "reasonChild": reasonChild,
		"reasonTask": reasonTask, "reasonGap": reasonGap,
	}
	out := map[string]string{}

	for line := range strings.SplitSeq(unscopedCreatesSpec, "\n") {
		if f := strings.Fields(line); len(f) > 1 {
			for _, a := range f[1:] {
				out[a] = reasons[f[0]]
			}
		}
	}

	return out
})
