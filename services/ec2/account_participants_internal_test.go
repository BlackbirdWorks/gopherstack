package ec2

import (
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const followAcctC = "333333333333"

func TestPeeringParticipantsMayUseTheConnection(t *testing.T) {
	t.Parallel()

	h, _ := newFollowHandler()
	vpcA := firstWithPrefix(t, mustDispatch(t, h, "CreateVpc", followAcctA, "CidrBlock", "10.40.0.0/16"), prefixVPC)
	vpcB := firstWithPrefix(t, mustDispatch(t, h, "CreateVpc", followAcctB, "CidrBlock", "10.41.0.0/16"), prefixVPC)

	pcx := firstWithPrefix(t, mustDispatch(t, h, "CreateVpcPeeringConnection", followAcctA,
		"VpcId", vpcA, "PeerVpcId", vpcB, "PeerOwnerId", followAcctB), prefixPCX)

	assert.Equal(t, "InvalidVpcPeeringConnectionID.NotFound",
		notFoundCode(t, h, "AcceptVpcPeeringConnection", followAcctC, "VpcPeeringConnectionId", pcx))
	mustDispatch(t, h, "AcceptVpcPeeringConnection", followAcctB, "VpcPeeringConnectionId", pcx)

	tgwA := firstWithPrefix(t, mustDispatch(t, h, "CreateTransitGateway", followAcctA), "tgw-")
	tgwB := firstWithPrefix(t, mustDispatch(t, h, "CreateTransitGateway", followAcctB), "tgw-")

	att := firstWithPrefix(t, mustDispatch(t, h, "CreateTransitGatewayPeeringAttachment", followAcctA,
		"TransitGatewayId", tgwA, "PeerTransitGatewayId", tgwB, "PeerAccountId", followAcctB,
		"PeerRegion", "us-east-1"), "tgw-attach-")

	assert.Equal(t, "InvalidTransitGatewayAttachmentID.NotFound",
		notFoundCode(t, h, "AcceptTransitGatewayPeeringAttachment", followAcctC, "TransitGatewayAttachmentId", att))
	mustDispatch(t, h, "AcceptTransitGatewayPeeringAttachment", followAcctB, "TransitGatewayAttachmentId", att)
}

func TestNestedInstanceReferencesAreOwnerChecked(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		action string
		kv     []string
	}{
		{name: "snapshots", action: "CreateSnapshots", kv: []string{"InstanceSpecification.InstanceId", "INST"}},
		{name: "credit", action: "ModifyInstanceCreditSpecification", kv: []string{
			"InstanceCreditSpecification.1.InstanceId",
			"INST",
			"InstanceCreditSpecification.1.CpuCredits",
			"unlimited",
		}},
		{name: "event window", action: "AssociateInstanceEventWindow", kv: []string{
			"AssociationTarget.InstanceId.1", "INST", "InstanceEventWindowId", "iew-0123456789abcdef0"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			h, _ := newFollowHandler()
			inst := firstWithPrefix(t, mustDispatch(t, h, "RunInstances", followAcctA, "ImageId", "ami-12345678",
				"InstanceType", "t3.micro", "MinCount", "1", "MaxCount", "1"), "i-")

			kv := slices.Clone(tt.kv)
			for i, v := range kv {
				if v == "INST" {
					kv[i] = inst
				}
			}

			assert.Equal(t, "InvalidInstanceID.NotFound", notFoundCode(t, h, tt.action, followAcctB, kv...))
		})
	}
}

func TestLaunchTemplateReferencesAreOwnerChecked(t *testing.T) {
	t.Parallel()

	h, _ := newFollowHandler()
	vpcA := firstWithPrefix(t, mustDispatch(t, h, "CreateVpc", followAcctA, "CidrBlock", "10.42.0.0/16"), prefixVPC)
	subnetA := firstWithPrefix(t, mustDispatch(t, h, "CreateSubnet", followAcctA, "VpcId", vpcA,
		"CidrBlock", "10.42.1.0/24"), "subnet-")

	lt := firstWithPrefix(t, mustDispatch(t, h, "CreateLaunchTemplate", "", "LaunchTemplateName", "open-template",
		"LaunchTemplateData.ImageId", "ami-12345678", "LaunchTemplateData.InstanceType", "t3.micro",
		"LaunchTemplateData.SubnetId", subnetA), prefixLT)

	assert.Equal(t, "InvalidSubnetID.NotFound", notFoundCode(t, h, "RunInstances", followAcctB,
		"MinCount", "1", "MaxCount", "1", "LaunchTemplate.LaunchTemplateId", lt))
}

func TestSupportabilityScoreCapacityRules(t *testing.T) {
	t.Parallel()

	tests := []struct {
		setup  func(b *InMemoryBackend)
		name   string
		zone   string
		want   string
		amount int
	}{
		{name: "other region zone", zone: "euw1-az1", amount: 1, want: supportHigh},
		{name: "expired reservation holds nothing", zone: "use1-az1", amount: 100, want: supportMedium,
			setup: func(b *InMemoryBackend) {
				b.capacityReservations.Put(&CapacityReservation{
					CapacityReservationID: "cr-1", InstanceType: "m5.large", AvailabilityZone: "us-east-1a",
					State: stateActive, EndDateType: crEndDateLimited, EndDate: time.Now().Add(-time.Hour),
					TotalInstanceCount: 200, AvailableInstanceCount: 200,
				})
			}},
		{name: "live reservation counts", zone: "use1-az1", amount: 100, want: supportHigh,
			setup: func(b *InMemoryBackend) {
				b.capacityReservations.Put(&CapacityReservation{
					CapacityReservationID: "cr-1", InstanceType: "m5.large", AvailabilityZone: "us-east-1a",
					State: stateActive, EndDateType: crEndDateLimited, EndDate: time.Now().Add(time.Hour),
					TotalInstanceCount: 200, AvailableInstanceCount: 200,
				})
			}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, b := newFollowHandler()
			if tt.setup != nil {
				tt.setup(b)
			}

			_, rows := b.SupportabilityScores([]string{tt.zone}, []string{"m5.large"}, tt.amount,
				supportUnitInstances, supportMarketOD)
			require.Len(t, rows, 1)
			assert.Equal(t, tt.want, rows[0].Score)
		})
	}
}

func TestSupportabilityMetadataMayOmitArchitectureLists(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		kv   []string
		ok   bool
	}{
		{name: "lists omitted", ok: true, kv: []string{
			"InstanceRequirementsWithMetadata.InstanceRequirements.VCpuCount.Min", "2",
			"InstanceRequirementsWithMetadata.InstanceRequirements.MemoryMiB.Min", "1024"}},
		{name: "requirements missing", kv: []string{
			"InstanceRequirementsWithMetadata.ArchitectureType.1", "x86_64"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			h, _ := newFollowHandler()
			kv := append([]string{
				"CapacityAmount", "1", "CapacityUnit", "instances", "MarketType", "on-demand",
				"CapacityAvailabilityZoneId.1", "use1-az1",
			}, tt.kv...)

			_, err := h.dispatch("GetCapacityManagerSupportabilityScores", scopeVals("", kv...), "r")
			if tt.ok {
				require.NoError(t, err)

				return
			}

			require.Error(t, err)
		})
	}
}
