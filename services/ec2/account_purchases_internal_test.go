package ec2

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type purchaseCase struct {
	setup      func(t *testing.T, h *Handler, b *InMemoryBackend)
	createVals func(t *testing.T, h *Handler) []string
	name       string
	prefix     string
	create     string
	foreign    string
	param      string
	describe   string
	code       string
}

func purchaseCases() []purchaseCase {
	return []purchaseCase{
		{name: "scheduled instance", prefix: prefixSCI, create: "PurchaseScheduledInstances",
			createVals: func(t *testing.T, _ *Handler) []string {
				t.Helper()

				return []string{
					"PurchaseRequest.1.PurchaseToken",
					"sit-us-east-1-c4large-weekly",
					"PurchaseRequest.1.InstanceCount",
					"1",
				}
			},
			foreign: "RunScheduledInstances", param: "ScheduledInstanceId",
			describe: "DescribeScheduledInstances", code: ErrScheduledInstanceNotFound.Error()},
		{name: "host reservation", prefix: prefixHR, create: "PurchaseHostReservation",
			createVals: func(t *testing.T, h *Handler) []string {
				t.Helper()

				host := firstWithPrefix(t, mustDispatch(t, h, "AllocateHosts", scopeAcctA, "InstanceType", "m5.large",
					"AvailabilityZone", "us-east-1a", "Quantity", "1"), prefixHost)

				return []string{"OfferingId", "hro-03f1c2a7d6e8b9012", "HostIdSet.1", host}
			},
			foreign: "DescribeHostReservations", param: "HostReservationIdSet.1",
			describe: "DescribeHostReservations", code: ErrHostReservationNotFound.Error()},
		{name: "reserved instances", prefix: prefixRI, create: "PurchaseReservedInstancesOffering",
			setup: func(_ *testing.T, _ *Handler, b *InMemoryBackend) {
				b.SeedReservedInstancesOffering(
					"offer-1",
					"m5.large",
					"us-east-1a",
					"Linux/UNIX",
					"No Upfront",
					"standard",
					31536000,
					0,
					0.1,
				)
			},
			createVals: func(t *testing.T, _ *Handler) []string {
				t.Helper()

				return []string{"ReservedInstancesOfferingId", "offer-1", "InstanceCount", "1"}
			},
			foreign: "DescribeReservedInstances", param: "ReservedInstancesId.1",
			describe: "DescribeReservedInstances", code: ErrReservedInstancesNotFound.Error()},
		{name: "capacity block", prefix: prefixCB, create: "PurchaseCapacityBlock",
			createVals: func(t *testing.T, h *Handler) []string {
				t.Helper()

				offers := mustDispatch(t, h, "DescribeCapacityBlockOfferings", scopeAcctA,
					"CapacityDurationHours", "24", "InstanceCount", "1", "InstanceType", "p5.48xlarge")

				return []string{
					"CapacityBlockOfferingId",
					firstWithPrefix(t, offers, "cbo-"),
					"InstancePlatform",
					"Linux/UNIX",
				}
			},
			foreign: "DescribeCapacityBlocks", param: "CapacityBlockId.1",
			describe: "DescribeCapacityBlocks", code: "InvalidCapacityBlockId.NotFound"},
	}
}

func TestPurchasedResourcesAreAccountScoped(t *testing.T) {
	t.Parallel()

	for _, tt := range purchaseCases() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := NewInMemoryBackend("000000000000", "us-east-1")
			h := NewHandler(b)

			if tt.setup != nil {
				tt.setup(t, h, b)
			}

			created := mustDispatch(t, h, tt.create, scopeAcctA, tt.createVals(t, h)...)
			ref := firstWithPrefix(t, created, tt.prefix)

			assert.Equal(t, tt.code, notFoundCode(t, h, tt.foreign, scopeAcctB, tt.param, ref))
			assert.NotContains(t, respStrings(mustDispatch(t, h, tt.describe, scopeAcctB)), ref)
			assert.Contains(t, respStrings(mustDispatch(t, h, tt.describe, scopeAcctA)), ref)
		})
	}
}

func TestImportedSnapshotIsOwned(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		create   string
		prefix   string
		describe string
		vals     []string
	}{
		{name: "snapshot", create: "ImportSnapshot", prefix: "snap-", describe: "DescribeSnapshots"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			h := NewHandler(NewInMemoryBackend("000000000000", "us-east-1"))
			ref := firstWithPrefix(t, mustDispatch(t, h, tt.create, scopeAcctA, tt.vals...), tt.prefix)

			assert.NotContains(t, respStrings(mustDispatch(t, h, tt.describe, scopeAcctB)), ref)
			assert.Contains(t, respStrings(mustDispatch(t, h, tt.describe, scopeAcctA)), ref)
		})
	}
}

func TestStoreAndRestoreImageTasksFollowImageOwner(t *testing.T) {
	t.Parallel()

	h := NewHandler(NewInMemoryBackend("000000000000", "us-east-1"))
	img := firstWithPrefix(t, mustDispatch(t, h, "CreateImage", scopeAcctA, "InstanceId", firstWithPrefix(t,
		mustDispatch(t, h, "RunInstances", scopeAcctA, "ImageId", "ami-12345678", "InstanceType", "m5.large",
			"MinCount", "1", "MaxCount", "1"), "i-"), "Name", "img"), "ami-")

	require.NotEmpty(t, notFoundCode(t, h, "CreateStoreImageTask", scopeAcctB, "ImageId", img, "Bucket", "b"))

	task := mustDispatch(t, h, "CreateStoreImageTask", scopeAcctA, "ImageId", img, "Bucket", "b")
	assert.Contains(t, respStrings(task), img+".bin")

	assert.NotContains(t, respStrings(mustDispatch(t, h, "DescribeStoreImageTasks", scopeAcctB)), img)
	assert.Contains(t, respStrings(mustDispatch(t, h, "DescribeStoreImageTasks", scopeAcctA)), img)

	restored := firstWithPrefix(t, mustDispatch(t, h, "CreateRestoreImageTask", scopeAcctB,
		"Bucket", "b", "ObjectKey", img+".bin", "Name", "r"), "ami-")
	assert.NotContains(t, respStrings(mustDispatch(t, h, "DescribeImages", scopeAcctA)), restored)
	assert.Contains(t, respStrings(mustDispatch(t, h, "DescribeImages", scopeAcctB)), restored)
}
