package rgtapi

import (
	"context"
	"strings"

	ampbackend "github.com/blackbirdworks/gopherstack/services/amp"
	amplifybackend "github.com/blackbirdworks/gopherstack/services/amplify"
	apigwv2backend "github.com/blackbirdworks/gopherstack/services/apigatewayv2"
	appintegrationsbackend "github.com/blackbirdworks/gopherstack/services/appintegrations"
	cloudhsmv2backend "github.com/blackbirdworks/gopherstack/services/cloudhsmv2"
	codegurureviewerbackend "github.com/blackbirdworks/gopherstack/services/codegurureviewer"
	connectbackend "github.com/blackbirdworks/gopherstack/services/connect"
	databrewbackend "github.com/blackbirdworks/gopherstack/services/databrew"
	iotbackend "github.com/blackbirdworks/gopherstack/services/iot"
	iotanalyticsbackend "github.com/blackbirdworks/gopherstack/services/iotanalytics"
	kafkabackend "github.com/blackbirdworks/gopherstack/services/kafka"
	rgtapibackend "github.com/blackbirdworks/gopherstack/services/resourcegroupstaggingapi"
	rumbackend "github.com/blackbirdworks/gopherstack/services/rum"
	textractbackend "github.com/blackbirdworks/gopherstack/services/textract"
	timestreaminfluxdbbackend "github.com/blackbirdworks/gopherstack/services/timestreaminfluxdb"

	"github.com/blackbirdworks/gopherstack/internal/wiring/common"
	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
)

// wireResourceGroupsTaggingSweep7 wires Amplify, IoT, IoT Analytics, DataBrew,
// MSK and Textract; API Gateway v2 is wired from Sweep6 ahead of API Gateway v1.
func wireResourceGroupsTaggingSweep7(
	bk rgtapibackend.StorageBackend,
	byName map[string]service.Registerable,
) {
	wireTaggingAmplify(bk, byName["Amplify"])
	wireTaggingIoT(bk, byName["IoT"])
	wireTaggingIoTAnalytics(bk, byName["IoTAnalytics"])
	wireTaggingDataBrew(bk, byName["DataBrew"])
	wireTaggingKafka(bk, byName["Kafka"])
	wireTaggingTextract(bk, byName["Textract"])
	wireTaggingGlobalAccelerator(bk, byName["GlobalAccelerator"])
	wireTaggingAMP(bk, byName["AMP"])
	wireTaggingAppIntegrations(bk, byName["AppIntegrations"])
	wireTaggingCloudHSMV2(bk, byName["CloudHSMV2"])
	wireTaggingCodeGuruReviewer(bk, byName["CodeGuruReviewer"])
	wireTaggingConnect(bk, byName["Connect"])
	wireTaggingRUM(bk, byName["RUM"])
	wireTaggingTimestreamInfluxDB(bk, byName["TimestreamInfluxDB"])
}

const (
	connectInstanceSegments = 2
	connectUseCaseSegments  = 5
)

func toTaggedResources[T ~struct {
	Tags map[string]string
	ARN  string
}](items []T, resourceTypeOf func(string) string) []rgtapibackend.TaggedResource {
	out := make([]rgtapibackend.TaggedResource, 0, len(items))
	for _, it := range items {
		e := common.TaggedARNEntry(it)
		out = append(out, rgtapibackend.TaggedResource{
			ResourceARN: e.ARN, ResourceType: resourceTypeOf(e.ARN), Tags: e.Tags,
		})
	}

	return out
}

func requestRegion(ctx context.Context, fallback string) string {
	if r := awsmeta.Region(ctx); r != "" {
		return r
	}

	return fallback
}

func wireTaggingAmplify(bk rgtapibackend.StorageBackend, reg service.Registerable) {
	if h, ok := reg.(*amplifybackend.Handler); ok {
		wireStdRegionalTagging[*amplifybackend.InMemoryBackend, amplifybackend.TaggedEntry](
			bk, "amplify", arnResourceType("amplify"),
			func(region string) any { return h.BackendFor(region) })
	}
}

func wireTaggingIoT(bk rgtapibackend.StorageBackend, reg service.Registerable) {
	if h, ok := reg.(*iotbackend.Handler); ok {
		wireStdRegionalTagging[*iotbackend.InMemoryBackend, iotbackend.TaggedEntry](
			bk, "iot", arnResourceType("iot"),
			func(region string) any { return h.BackendFor(region) })
	}
}

func wireTaggingIoTAnalytics(bk rgtapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*iotanalyticsbackend.Handler)
	if !ok {
		return
	}

	wireRegionalTagging(bk, regionalTagSpec[*iotanalyticsbackend.InMemoryBackend]{
		arnService:     "iotanalytics",
		resourceTypeOf: arnResourceType("iotanalytics"),
		backendFor: regionalBackendFor[*iotanalyticsbackend.InMemoryBackend](
			func(region string) any { return h.BackendFor(region) }),
		list: func(b *iotanalyticsbackend.InMemoryBackend) []common.TaggedARNEntry {
			return taggedEntries(b.TaggedResources())
		},
		inventory: func(b *iotanalyticsbackend.InMemoryBackend) []common.TaggedARNEntry {
			return taggedEntries(b.InventoryResources())
		},
		tag: func(b *iotanalyticsbackend.InMemoryBackend, _ context.Context, arn string, tags map[string]string) error {
			return b.TagResource(arn, common.MapToTagSlice(tags, func(k, v string) iotanalyticsbackend.TagDTO {
				return iotanalyticsbackend.TagDTO{Key: k, Value: v}
			}))
		},
		untag: func(b *iotanalyticsbackend.InMemoryBackend, _ context.Context, arn string, keys []string) error {
			return b.UntagResource(arn, keys)
		},
	})
}

func wireTaggingDataBrew(bk rgtapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*databrewbackend.Handler)
	if !ok {
		return
	}

	dbBk, ok := h.Backend.(*databrewbackend.InMemoryBackend)
	if !ok {
		return
	}

	registerInventory(bk, func(ctx context.Context) []databrewbackend.TaggedEntry {
		return dbBk.InventoryResources(requestRegion(ctx, dbBk.Region()))
	}, arnResourceType("databrew"))

	registerTaggingService(
		bk,
		func(ctx context.Context) []rgtapibackend.TaggedResource {
			return toTaggedResources(
				dbBk.TaggedResources(requestRegion(ctx, dbBk.Region())), arnResourceType("databrew"))
		},
		"databrew",
		func(ctx context.Context, arn string, tags map[string]string) error {
			return dbBk.UpdateTagsByArn(databrewbackend.WithRegion(ctx, originRegion(ctx, arn)), arn, tags, nil)
		},
		func(ctx context.Context, arn string, keys []string) error {
			return dbBk.UpdateTagsByArn(databrewbackend.WithRegion(ctx, originRegion(ctx, arn)), arn, nil, keys)
		},
	)
}

func wireTaggingKafka(bk rgtapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*kafkabackend.Handler)
	if !ok {
		return
	}

	kBk, ok := h.Backend.(*kafkabackend.InMemoryBackend)
	if !ok {
		return
	}

	registerInventory(bk, func(ctx context.Context) []kafkabackend.TaggedEntry {
		return kBk.InventoryResources(requestRegion(ctx, kBk.Region()))
	}, arnResourceType("kafka"))

	registerTaggingService(
		bk,
		func(ctx context.Context) []rgtapibackend.TaggedResource {
			return toTaggedResources(
				kBk.TaggedResources(requestRegion(ctx, kBk.Region())), arnResourceType("kafka"))
		},
		"kafka",
		kBk.TagResource,
		kBk.UntagResource,
	)
}

func wireTaggingTextract(bk rgtapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*textractbackend.Handler)
	if !ok {
		return
	}

	tBk, ok := h.Backend.(*textractbackend.InMemoryBackend)
	if !ok {
		return
	}

	registerInventory(bk, func(ctx context.Context) []textractbackend.TaggedEntry {
		return tBk.InventoryResources(requestRegion(ctx, tBk.Region()))
	}, arnResourceType("textract"))

	registerTaggingService(
		bk,
		func(ctx context.Context) []rgtapibackend.TaggedResource {
			return toTaggedResources(
				tBk.TaggedResources(requestRegion(ctx, tBk.Region())), arnResourceType("textract"))
		},
		"textract",
		tBk.TagResource,
		tBk.UntagResource,
	)
}

// wireTaggingAPIGatewayV2 shares the "apigateway" ARN namespace with API Gateway v1
// (domainnames and vpclinks collide), so it claims an ARN only when a v2 resource
// exists and must be registered ahead of wireTaggingAPIGateway.
func wireTaggingAPIGatewayV2(bk rgtapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*apigwv2backend.Handler)
	if !ok {
		return
	}

	backendFor := func(ctx context.Context, arn string) *apigwv2backend.InMemoryBackend {
		b, _ := h.BackendFor(originRegion(ctx, arn)).(*apigwv2backend.InMemoryBackend)

		return b
	}

	ownsARN := func(b *apigwv2backend.InMemoryBackend, arn string) bool {
		if b == nil || !common.ARNServiceIs(arn, "apigateway") {
			return false
		}

		_, err := b.GetTags(arn)

		return err == nil
	}

	bk.RegisterProvider(func(ctx context.Context) []rgtapibackend.TaggedResource {
		b := backendFor(ctx, "")
		if b == nil {
			return nil
		}

		return toTaggedResources(b.TaggedResources(), apigatewayResourceType)
	})
	registerInventoryProvider(bk, func(ctx context.Context) []rgtapibackend.TaggedResource {
		b := backendFor(ctx, "")
		if b == nil {
			return nil
		}

		return toTaggedResources(b.InventoryResources(), apigatewayResourceType)
	})
	bk.RegisterARNTagger(func(ctx context.Context, arn string, tags map[string]string) (bool, error) {
		b := backendFor(ctx, arn)
		if !ownsARN(b, arn) {
			return false, nil
		}

		return true, b.TagResource(arn, tags)
	})
	bk.RegisterARNUntagger(func(ctx context.Context, arn string, keys []string) (bool, error) {
		b := backendFor(ctx, arn)
		if !ownsARN(b, arn) {
			return false, nil
		}

		return true, b.UntagResource(arn, keys)
	})
}

func wireTaggingAMP(bk rgtapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*ampbackend.Handler)
	if !ok {
		return
	}

	b := h.Backend
	resourceType := arnResourceType("aps")
	registerInventory(bk, b.InventoryResources, resourceType)

	registerTaggingService(
		bk,
		func(ctx context.Context) []rgtapibackend.TaggedResource {
			return toTaggedResources(b.TaggedResources(ctx), resourceType)
		},
		"aps",
		func(ctx context.Context, arn string, tags map[string]string) error {
			return b.TagResource(inRegion(ctx, originRegion(ctx, arn)), arn, tags)
		},
		func(ctx context.Context, arn string, keys []string) error {
			return b.UntagResource(inRegion(ctx, originRegion(ctx, arn)), arn, keys)
		},
	)
}

func wireTaggingAppIntegrations(bk rgtapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*appintegrationsbackend.Handler)
	if !ok {
		return
	}

	b := h.Backend
	resourceType := arnResourceType("app-integrations")
	registerInventory(bk, b.InventoryResources, resourceType)

	registerTaggingService(
		bk,
		func(ctx context.Context) []rgtapibackend.TaggedResource {
			return toTaggedResources(b.TaggedResources(ctx), resourceType)
		},
		"app-integrations",
		func(_ context.Context, arn string, tags map[string]string) error { return b.TagResource(arn, tags) },
		func(_ context.Context, arn string, keys []string) error { return b.UntagResource(arn, keys) },
	)
}

func wireTaggingCloudHSMV2(bk rgtapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*cloudhsmv2backend.Handler)
	if !ok {
		return
	}

	b := h.Backend
	resourceType := arnResourceType("cloudhsm")
	registerInventory(bk, b.InventoryResources, resourceType)

	registerTaggingService(
		bk,
		func(ctx context.Context) []rgtapibackend.TaggedResource {
			return toTaggedResources(b.TaggedResources(ctx), resourceType)
		},
		"cloudhsm",
		func(ctx context.Context, arn string, tags map[string]string) error {
			return b.TagResourceByARN(inRegion(ctx, originRegion(ctx, arn)), arn, tags)
		},
		func(ctx context.Context, arn string, keys []string) error {
			return b.UntagResource(inRegion(ctx, originRegion(ctx, arn)), arn, keys)
		},
	)
}

func wireTaggingCodeGuruReviewer(bk rgtapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*codegurureviewerbackend.Handler)
	if !ok {
		return
	}

	b := h.Backend
	resourceType := arnResourceType("codeguru-reviewer")
	registerInventory(bk, b.InventoryResources, resourceType)

	registerTaggingService(
		bk,
		func(ctx context.Context) []rgtapibackend.TaggedResource {
			return toTaggedResources(b.TaggedResources(ctx), resourceType)
		},
		"codeguru-reviewer",
		func(_ context.Context, arn string, tags map[string]string) error { return b.TagResource(arn, tags) },
		func(_ context.Context, arn string, keys []string) error { return b.UntagResource(arn, keys) },
	)
}

func wireTaggingRUM(bk rgtapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*rumbackend.Handler)
	if !ok {
		return
	}

	b := h.Backend
	resourceType := arnResourceType("rum")
	registerInventory(bk, b.InventoryResources, resourceType)

	registerTaggingService(
		bk,
		func(ctx context.Context) []rgtapibackend.TaggedResource {
			return toTaggedResources(b.TaggedResources(ctx), resourceType)
		},
		"rum",
		func(ctx context.Context, arn string, tags map[string]string) error {
			return b.TagResource(inRegion(ctx, originRegion(ctx, arn)), arn, tags)
		},
		func(ctx context.Context, arn string, keys []string) error {
			return b.UntagResource(inRegion(ctx, originRegion(ctx, arn)), arn, keys)
		},
	)
}

func wireTaggingTimestreamInfluxDB(bk rgtapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*timestreaminfluxdbbackend.Handler)
	if !ok {
		return
	}

	b := h.Backend
	resourceType := arnResourceType("timestream-influxdb")
	registerInventory(bk, b.InventoryResources, resourceType)

	registerTaggingService(
		bk,
		func(ctx context.Context) []rgtapibackend.TaggedResource {
			return toTaggedResources(b.TaggedResources(ctx), resourceType)
		},
		"timestream-influxdb",
		func(ctx context.Context, arn string, tags map[string]string) error {
			return b.TagResource(inRegion(ctx, originRegion(ctx, arn)), arn, tags)
		},
		func(ctx context.Context, arn string, keys []string) error {
			return b.UntagResource(inRegion(ctx, originRegion(ctx, arn)), arn, keys)
		},
	)
}

// connectResourceType names a Connect ARN "connect:instance", "connect:phone-number" or, for
// resources nested under an instance, "connect:instance/<kind>" (nested use cases add "/use-case").
func connectResourceType(arn string) string {
	_, resource, ok := strings.Cut(arn, ":connect:")
	if !ok {
		return "connect"
	}

	_, resource, _ = strings.Cut(resource, ":")
	_, resource, _ = strings.Cut(resource, ":")
	segs := strings.Split(resource, "/")

	switch {
	case len(segs) <= connectInstanceSegments:
		return "connect:" + segs[0]
	case len(segs) > connectUseCaseSegments && segs[connectUseCaseSegments-1] == "use-case":
		return "connect:" + segs[0] + "/" + segs[2] + "/use-case"
	default:
		return "connect:" + segs[0] + "/" + segs[2]
	}
}

func wireTaggingConnect(bk rgtapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*connectbackend.Handler)
	if !ok {
		return
	}

	b := h.Backend
	registerInventory(bk, b.InventoryResources, connectResourceType)

	registerTaggingService(
		bk,
		func(ctx context.Context) []rgtapibackend.TaggedResource {
			return toTaggedResources(b.TaggedResources(ctx), connectResourceType)
		},
		"connect",
		func(_ context.Context, arn string, tags map[string]string) error { return b.TagResource(arn, tags) },
		func(_ context.Context, arn string, keys []string) error { return b.UntagResource(arn, keys) },
	)
}

type inventoryRegistrar interface {
	RegisterInventoryProvider(p rgtapibackend.ResourceProvider)
}

// registerInventoryProvider hands p to the tagging backend as a source of every resource, tagged or not.
func registerInventoryProvider(bk rgtapibackend.StorageBackend, p rgtapibackend.ResourceProvider) {
	if r, ok := bk.(inventoryRegistrar); ok {
		r.RegisterInventoryProvider(p)
	}
}

// registerInventory exposes a service's untagged resources to Resource Explorer through the tagging backend.
func registerInventory[T ~struct {
	Tags map[string]string
	ARN  string
}](bk rgtapibackend.StorageBackend, list func(context.Context) []T, resourceTypeOf func(string) string) {
	registerInventoryProvider(bk, func(ctx context.Context) []rgtapibackend.TaggedResource {
		return toTaggedResources(list(ctx), resourceTypeOf)
	})
}

// registerInventoryFn is registerInventory for a listing that needs no context.
func registerInventoryFn[T ~struct {
	Tags map[string]string
	ARN  string
}](bk rgtapibackend.StorageBackend, list func() []T, resourceTypeOf func(string) string) {
	registerInventory(bk, func(context.Context) []T { return list() }, resourceTypeOf)
}
