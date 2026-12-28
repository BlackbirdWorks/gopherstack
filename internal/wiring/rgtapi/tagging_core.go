package rgtapi

import (
	"context"
	"fmt"
	"strings"

	"github.com/blackbirdworks/gopherstack/internal/wiring/common"
	"github.com/blackbirdworks/gopherstack/pkgs/arn"
	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	athenabackend "github.com/blackbirdworks/gopherstack/services/athena"
	backupbackend "github.com/blackbirdworks/gopherstack/services/backup"
	batchbackend "github.com/blackbirdworks/gopherstack/services/batch"
	cloudfrontbackend "github.com/blackbirdworks/gopherstack/services/cloudfront"
	cwlogsbackend "github.com/blackbirdworks/gopherstack/services/cloudwatchlogs"
	directconnectbackend "github.com/blackbirdworks/gopherstack/services/directconnect"
	docdbbackend "github.com/blackbirdworks/gopherstack/services/docdb"
	ecrbackend "github.com/blackbirdworks/gopherstack/services/ecr"
	ecsbackend "github.com/blackbirdworks/gopherstack/services/ecs"
	efsbackend "github.com/blackbirdworks/gopherstack/services/efs"
	eksbackend "github.com/blackbirdworks/gopherstack/services/eks"
	elasticachebackend "github.com/blackbirdworks/gopherstack/services/elasticache"
	emrbackend "github.com/blackbirdworks/gopherstack/services/emr"
	firehosebackend "github.com/blackbirdworks/gopherstack/services/firehose"
	gluebackend "github.com/blackbirdworks/gopherstack/services/glue"
	grafanabackend "github.com/blackbirdworks/gopherstack/services/grafana"
	kinesisbackend "github.com/blackbirdworks/gopherstack/services/kinesis"
	kmsbackend "github.com/blackbirdworks/gopherstack/services/kms"
	lambdabackend "github.com/blackbirdworks/gopherstack/services/lambda"
	lightsailbackend "github.com/blackbirdworks/gopherstack/services/lightsail"
	mgnbackend "github.com/blackbirdworks/gopherstack/services/mgn"
	mqbackend "github.com/blackbirdworks/gopherstack/services/mq"
	neptunebackend "github.com/blackbirdworks/gopherstack/services/neptune"
	networkmanagerbackend "github.com/blackbirdworks/gopherstack/services/networkmanager"
	opensearchbackend "github.com/blackbirdworks/gopherstack/services/opensearch"
	outpostsbackend "github.com/blackbirdworks/gopherstack/services/outposts"
	rdsbackend "github.com/blackbirdworks/gopherstack/services/rds"
	redshiftbackend "github.com/blackbirdworks/gopherstack/services/redshift"
	resiliencehubbackend "github.com/blackbirdworks/gopherstack/services/resiliencehub"
	resourcegroupstaggingapibackend "github.com/blackbirdworks/gopherstack/services/resourcegroupstaggingapi"
	sagemakerbackend "github.com/blackbirdworks/gopherstack/services/sagemaker"
	secretsmanagerbackend "github.com/blackbirdworks/gopherstack/services/secretsmanager"
	snsbackend "github.com/blackbirdworks/gopherstack/services/sns"
	sqsbackend "github.com/blackbirdworks/gopherstack/services/sqs"
	sfnbackend "github.com/blackbirdworks/gopherstack/services/stepfunctions"
	wafv2backend "github.com/blackbirdworks/gopherstack/services/wafv2"
)

func wireTaggingSQS(
	bk resourcegroupstaggingapibackend.StorageBackend,
	sqsReg service.Registerable,
) {
	sqsH, ok := sqsReg.(*sqsbackend.Handler)
	if !ok {
		return
	}

	sqsBk, ok := sqsH.Backend.(*sqsbackend.InMemoryBackend)
	if !ok {
		return
	}

	wireTaggingARNResources(
		bk, "sqs", constantResourceType("sqs:queue"),
		func() []common.TaggedARNEntry {
			queues := sqsBk.TaggedQueues()
			out := make([]common.TaggedARNEntry, 0, len(queues))
			for _, q := range queues {
				out = append(out, common.TaggedARNEntry{ARN: q.ARN, Tags: q.Tags})
			}

			return out
		},
		nil,
		sqsBk.TagQueueByARN,
		sqsBk.UntagQueueByARN,
	)
}

func wireTaggingSNS(
	bk resourcegroupstaggingapibackend.StorageBackend,
	snsReg service.Registerable,
) {
	snsH, ok := snsReg.(*snsbackend.Handler)
	if !ok {
		return
	}

	snsBk, ok := snsH.Backend.(*snsbackend.InMemoryBackend)
	if !ok {
		return
	}

	wireTaggingARNResources(
		bk, "sns", constantResourceType("sns:topic"),
		func() []common.TaggedARNEntry {
			topics := snsBk.TaggedTopics()
			out := make([]common.TaggedARNEntry, 0, len(topics))
			for _, t := range topics {
				out = append(out, common.TaggedARNEntry{ARN: t.ARN, Tags: t.Tags})
			}

			return out
		},
		nil,
		snsBk.TagTopicByARN,
		snsBk.UntagTopicByARN,
	)
}

func wireTaggingLambda(
	bk resourcegroupstaggingapibackend.StorageBackend,
	lambdaReg service.Registerable,
) {
	lambdaH, ok := lambdaReg.(*lambdabackend.Handler)
	if !ok {
		return
	}

	registerTaggingService(
		bk,
		func(ctx context.Context) []resourcegroupstaggingapibackend.TaggedResource {
			fns := lambdaH.TaggedFunctions(ctx)
			out := make([]resourcegroupstaggingapibackend.TaggedResource, 0, len(fns))
			for _, f := range fns {
				out = append(out, resourcegroupstaggingapibackend.TaggedResource{
					ResourceARN:  f.ARN,
					ResourceType: "lambda:function",
					Tags:         f.Tags,
				})
			}

			return out
		},
		"lambda",
		lambdaH.TagFunctionByARN,
		lambdaH.UntagFunctionByARN,
	)
}

func wireTaggingKMS(
	bk resourcegroupstaggingapibackend.StorageBackend,
	kmsReg service.Registerable,
) {
	kmsH, ok := kmsReg.(*kmsbackend.Handler)
	if !ok {
		return
	}

	registerTaggingService(
		bk,
		func(ctx context.Context) []resourcegroupstaggingapibackend.TaggedResource {
			keys := kmsH.TaggedKeys(ctx)
			out := make([]resourcegroupstaggingapibackend.TaggedResource, 0, len(keys))
			for _, k := range keys {
				out = append(out, resourcegroupstaggingapibackend.TaggedResource{
					ResourceARN:  k.ARN,
					ResourceType: "kms:key",
					Tags:         k.Tags,
				})
			}

			return out
		},
		"kms",
		kmsH.TagKeyByARN,
		kmsH.UntagKeyByARN,
	)
}

func wireTaggingSM(bk resourcegroupstaggingapibackend.StorageBackend, smReg service.Registerable) {
	smH, ok := smReg.(*secretsmanagerbackend.Handler)
	if !ok {
		return
	}

	smBk, ok := smH.Backend.(*secretsmanagerbackend.InMemoryBackend)
	if !ok {
		return
	}

	registerTaggingService(
		bk,
		func(ctx context.Context) []resourcegroupstaggingapibackend.TaggedResource {
			secrets := smBk.TaggedSecrets(ctx)
			out := make([]resourcegroupstaggingapibackend.TaggedResource, 0, len(secrets))
			for _, s := range secrets {
				out = append(out, resourcegroupstaggingapibackend.TaggedResource{
					ResourceARN:  s.ARN,
					ResourceType: "secretsmanager:secret",
					Tags:         s.Tags,
				})
			}

			return out
		},
		"secretsmanager",
		smBk.TagSecretByARN,
		smBk.UntagSecretByARN,
	)
}

// wireTaggingECS wires the ECS backend into the Resource Groups Tagging API. ECS keeps
// tags for every resource kind it supports (clusters, services, task definitions,
// container instances, task sets, capacity providers) in one flat ARN-keyed side map,
// so common.ResourceTypeFromARN derives the per-resource type instead of a hand-written
// wiring function per ECS resource kind.
func wireTaggingECS(bk resourcegroupstaggingapibackend.StorageBackend, ecsReg service.Registerable) {
	ecsH, ok := ecsReg.(*ecsbackend.Handler)
	if !ok {
		return
	}

	home, ok := ecsH.Backend.(*ecsbackend.InMemoryBackend)
	if !ok {
		return
	}

	in := common.RegionalBackend[*ecsbackend.InMemoryBackend](ecsH.BackendFor, home)

	registerInventoryProvider(bk, func(ctx context.Context) []resourcegroupstaggingapibackend.TaggedResource {
		return toTaggedResources(in(awsmeta.Region(ctx)).InventoryResources(), arnResourceType("ecs"))
	})

	registerTaggingService(
		bk,
		func(ctx context.Context) []resourcegroupstaggingapibackend.TaggedResource {
			items := in(awsmeta.Region(ctx)).TaggedResources()
			out := make([]resourcegroupstaggingapibackend.TaggedResource, 0, len(items))
			for _, item := range items {
				out = append(out, resourcegroupstaggingapibackend.TaggedResource{
					ResourceARN: item.ARN, ResourceType: common.ResourceTypeFromARN(item.ARN, "ecs"), Tags: item.Tags,
				})
			}

			return out
		},
		"ecs",
		func(_ context.Context, arn string, newTags map[string]string) error {
			return in(
				common.ARNRegion(arn),
			).TagResource(arn, common.MapToTagSlice(newTags, func(k, v string) ecsbackend.Tag {
				return ecsbackend.Tag{Key: k, Value: v}
			}))
		},
		func(_ context.Context, arn string, keys []string) error {
			return in(common.ARNRegion(arn)).UntagResource(arn, keys)
		},
	)
}

// wireTaggingAthena wires the Athena backend into the Resource Groups Tagging API.
// Like ECS, Athena keeps tags for every resource kind it supports (workgroups, data
// catalogs, capacity reservations, notebooks) in one flat ARN-keyed map, so
// common.ResourceTypeFromARN derives the per-resource type.
func wireTaggingAthena(bk resourcegroupstaggingapibackend.StorageBackend, athenaReg service.Registerable) {
	if h, ok := athenaReg.(*athenabackend.Handler); ok {
		wireStdRegionalTagging[*athenabackend.InMemoryBackend, athenabackend.TaggedEntry](
			bk, "athena", arnResourceType("athena"),
			func(region string) any { return h.RegionHandler(region).Backend })
	}
}

// wireTaggingGlue wires the Glue backend into the Resource Groups Tagging API. Glue
// has the widest resource-kind spread of the services wired this pass (databases,
// crawlers, jobs, data quality rulesets, connections, triggers, workflows), all under
// the same "glue:type/id" ARN convention, so common.ResourceTypeFromARN derives the type for
// every kind uniformly instead of one wiring function apiece.
func wireTaggingGlue(bk resourcegroupstaggingapibackend.StorageBackend, glueReg service.Registerable) {
	if h, ok := glueReg.(*gluebackend.Handler); ok {
		wireStdRegionalTagging[*gluebackend.InMemoryBackend, gluebackend.TaggedEntry](
			bk, "glue", arnResourceType("glue"),
			func(region string) any { return h.RegionHandler(region).Backend })
	}
}

// wireTaggingECR wires the ECR backend into the Resource Groups Tagging API. ECR only
// exposes repository ARNs for tagging (a single resource kind), matching real AWS.
// TagResource/UntagResource take a context (used elsewhere for endpoint resolution),
// so this uses registerTaggingService directly rather than the ctx-dropping
// wireTaggingARNResources helper.
func wireTaggingECR(bk resourcegroupstaggingapibackend.StorageBackend, ecrReg service.Registerable) {
	h, ok := ecrReg.(*ecrbackend.Handler)
	if !ok {
		return
	}

	wireRegionalTagging(bk, regionalTagSpec[*ecrbackend.InMemoryBackend]{
		arnService:     "ecr",
		resourceTypeOf: constantResourceType("ecr:repository"),
		backendFor: regionalBackendFor[*ecrbackend.InMemoryBackend](
			func(r string) any { return h.RegionHandler(r).Backend }),
		list: func(b *ecrbackend.InMemoryBackend) []common.TaggedARNEntry {
			return taggedEntries(b.TaggedResources())
		},
		inventory: func(b *ecrbackend.InMemoryBackend) []common.TaggedARNEntry {
			return taggedEntries(b.InventoryResources())
		},
		tag: func(b *ecrbackend.InMemoryBackend, ctx context.Context, arn string, t map[string]string) error {
			return b.TagResource(ctx, arn, t)
		},
		untag: func(b *ecrbackend.InMemoryBackend, ctx context.Context, arn string, k []string) error {
			return b.UntagResource(ctx, arn, k)
		},
	})
}

// wireTaggingKinesis wires the Kinesis backend into the Resource Groups Tagging API.
// Kinesis only exposes stream ARNs for tagging (a single resource kind). TagResource/
// UntagResource take *TagResourceInput/*UntagResourceInput rather than bare
// (arn, tags)/(arn, keys) parameters, so this uses registerTaggingService directly.
func wireTaggingKinesis(bk resourcegroupstaggingapibackend.StorageBackend, kinesisReg service.Registerable) {
	kinesisH, ok := kinesisReg.(*kinesisbackend.Handler)
	if !ok {
		return
	}

	kinesisBk, ok := kinesisH.Backend.(*kinesisbackend.InMemoryBackend)
	if !ok {
		return
	}

	registerInventoryFn(bk, kinesisBk.InventoryResources, constantResourceType("kinesis:stream"))

	registerTaggingService(
		bk,
		func(_ context.Context) []resourcegroupstaggingapibackend.TaggedResource {
			items := kinesisBk.TaggedStreams()
			out := make([]resourcegroupstaggingapibackend.TaggedResource, 0, len(items))
			for _, item := range items {
				out = append(out, resourcegroupstaggingapibackend.TaggedResource{
					ResourceARN:  item.ARN,
					ResourceType: "kinesis:stream",
					Tags:         item.Tags,
				})
			}

			return out
		},
		"kinesis",
		func(ctx context.Context, arn string, newTags map[string]string) error {
			return kinesisBk.TagResource(ctx, &kinesisbackend.TagResourceInput{ResourceARN: arn, Tags: newTags})
		},
		func(ctx context.Context, arn string, keys []string) error {
			return kinesisBk.UntagResource(ctx, &kinesisbackend.UntagResourceInput{ResourceARN: arn, TagKeys: keys})
		},
	)
}

// wireTaggingStepFunctions wires the Step Functions backend into the Resource Groups
// Tagging API. State machines, activities, and state machine aliases share the same
// ARN-keyed tag store on the Handler itself (not the storage backend -- see
// stepfunctions.Handler.TaggedResources), and their ARNs use the "states" service
// namespace (arn:aws:states:{region}:{account}:stateMachine:{name}), not "stepfunctions".
func wireTaggingStepFunctions(bk resourcegroupstaggingapibackend.StorageBackend, sfnReg service.Registerable) {
	sfnH, ok := sfnReg.(*sfnbackend.Handler)
	if !ok {
		return
	}

	wireTaggingARNResources(
		bk, "states",
		func(arn string) string { return common.ResourceTypeFromARN(arn, "states") },
		func() []common.TaggedARNEntry { return taggedEntries(sfnH.TaggedResources()) },
		func(ctx context.Context) []common.TaggedARNEntry { return taggedEntries(sfnH.InventoryResources(ctx)) },
		sfnH.TagResourceByARN,
		sfnH.UntagResourceByARN,
	)
}

// wireTaggingCloudFront wires the CloudFront backend into the Resource Groups Tagging
// API. CloudFront keeps tags for every resource kind it supports (distributions,
// streaming distributions, trust stores, distribution tenants, connection groups,
// connection functions, anycast IP lists) behind one taggableTags lookup, so
// common.ResourceTypeFromARN derives the per-resource type instead of a hand-written wiring
// function per kind.
func wireTaggingCloudFront(bk resourcegroupstaggingapibackend.StorageBackend, cfReg service.Registerable) {
	cfH, ok := cfReg.(*cloudfrontbackend.Handler)
	if !ok {
		return
	}

	cfBk := cfH.Backend
	if cfBk == nil {
		return
	}

	wireTaggingARNResources(
		bk, "cloudfront",
		func(arn string) string { return common.ResourceTypeFromARN(arn, "cloudfront") },
		func() []common.TaggedARNEntry { return taggedEntries(cfBk.TaggedResources()) },
		func(_ context.Context) []common.TaggedARNEntry { return taggedEntries(cfBk.InventoryResources()) },
		cfBk.TagResource,
		cfBk.UntagResource,
	)
}

// wireTaggingEKS wires the EKS backend into the Resource Groups Tagging API. EKS keeps
// tags for every resource kind it supports (clusters, nodegroups, access entries,
// addons, fargate profiles, pod identity associations, capabilities, Anywhere
// subscriptions) in typed stores searched by resourceARN, so common.ResourceTypeFromARN
// derives the per-resource type instead of a hand-written wiring function per kind.
func wireTaggingEKS(bk resourcegroupstaggingapibackend.StorageBackend, eksReg service.Registerable) {
	if h, ok := eksReg.(*eksbackend.Handler); ok {
		wireStdRegionalTagging[*eksbackend.InMemoryBackend, eksbackend.TaggedEntry](
			bk, "eks", arnResourceType("eks"),
			func(region string) any { return h.BackendFor(region) })
	}
}

// wireTaggingBatch wires the Batch backend into the Resource Groups Tagging API. Batch
// keeps tags for every resource kind it supports (compute environments, job queues, job
// definitions, jobs, consumable resources, scheduling policies, service environments,
// service jobs) in one flat ARN-keyed lookup, so common.ResourceTypeFromARN derives the
// per-resource type. TagResource/UntagResource take a context (used elsewhere for
// region resolution), so this uses wireTaggingCtxARNResources rather than the
// ctx-dropping wireTaggingARNResources helper.
func wireTaggingBatch(bk resourcegroupstaggingapibackend.StorageBackend, batchReg service.Registerable) {
	batchH, ok := batchReg.(*batchbackend.Handler)
	if !ok {
		return
	}

	batchBk := batchH.Backend
	if batchBk == nil {
		return
	}

	wireTaggingCtxARNResources(
		bk, "batch",
		func(arn string) string { return common.ResourceTypeFromARN(arn, "batch") },
		func() []common.TaggedARNEntry { return taggedEntries(batchBk.TaggedResources()) },
		func(_ context.Context) []common.TaggedARNEntry { return taggedEntries(batchBk.InventoryResources()) },
		batchBk.TagResource,
		batchBk.UntagResource,
	)
}

// wireTaggingWAFv2 wires the WAFv2 backend into the Resource Groups Tagging API. WAFv2
// keeps tags for every resource kind it supports (web ACLs, IP sets, regex pattern
// sets, rule groups) behind one lookupTaggedResource lookup, so wafv2ResourceType
// derives the per-resource type (see its doc comment for why common.ResourceTypeFromARN isn't
// enough here). TagResource/UntagResource take a context, so this uses
// wireTaggingCtxARNResources rather than the ctx-dropping wireTaggingARNResources
// helper.
func wireTaggingWAFv2(bk resourcegroupstaggingapibackend.StorageBackend, wafReg service.Registerable) {
	wafH, ok := wafReg.(*wafv2backend.Handler)
	if !ok {
		return
	}

	wafBk, ok := wafH.Backend.(*wafv2backend.InMemoryBackend)
	if !ok {
		return
	}

	wireTaggingCtxARNResources(
		bk, "wafv2",
		wafv2ResourceType,
		func() []common.TaggedARNEntry { return taggedEntries(wafBk.TaggedResources()) },
		func(_ context.Context) []common.TaggedARNEntry { return taggedEntries(wafBk.InventoryResources()) },
		wafBk.TagResource,
		wafBk.UntagResource,
	)
}

// wireTaggingBackup wires the Backup backend into the Resource Groups Tagging API.
// Backup keeps tags for every resource kind it supports (backup vaults, backup plans,
// frameworks, report plans) in typed stores searched by ARN index, so
// common.ResourceTypeFromARN derives the per-resource type instead of a hand-written wiring
// function per kind.
func wireTaggingBackup(bk resourcegroupstaggingapibackend.StorageBackend, backupReg service.Registerable) {
	if h, ok := backupReg.(*backupbackend.Handler); ok {
		wireStdRegionalTagging[*backupbackend.InMemoryBackend, backupbackend.TaggedEntry](
			bk, "backup", arnResourceType("backup"),
			func(region string) any { return h.RegionHandler(region).Backend })
	}
}

// wireTaggingEFS wires the EFS backend into the Resource Groups Tagging API. EFS keeps
// tags for every resource kind it supports (file systems, access points) in typed
// stores, so common.ResourceTypeFromARN derives the per-resource type. EFS ARNs use the
// "elasticfilesystem" service namespace, not "efs". TagResource/UntagResource take a
// context (used elsewhere for region resolution), so this uses wireTaggingCtxARNResources
// rather than the ctx-dropping wireTaggingARNResources helper.
func wireTaggingEFS(bk resourcegroupstaggingapibackend.StorageBackend, efsReg service.Registerable) {
	efsH, ok := efsReg.(*efsbackend.Handler)
	if !ok {
		return
	}

	efsBk := efsH.Backend
	if efsBk == nil {
		return
	}

	wireTaggingCtxARNResources(
		bk, "elasticfilesystem",
		func(arn string) string { return common.ResourceTypeFromARN(arn, "elasticfilesystem") },
		func() []common.TaggedARNEntry { return taggedEntries(efsBk.TaggedResources()) },
		func(_ context.Context) []common.TaggedARNEntry { return taggedEntries(efsBk.InventoryResources()) },
		efsBk.TagResource,
		efsBk.UntagResource,
	)
}

// neptuneResourceType derives the resource-type string for a Neptune-owned ARN by
// reading the ARN's own service segment (fields[2]) rather than assuming one, since
// Neptune's single flat tag store spans two ARN services: "neptune" for DB clusters
// and instances (services/neptune/db_clusters.go:70, db_instances.go:32) and "rds" for
// parameter groups, subnet groups, and cluster snapshots
// (services/neptune/cluster_parameter_groups.go:47, subnet_groups.go:41,
// cluster_snapshots.go:44) -- the same "rds" segment the separate RDS and DocumentDB
// backends use.
func neptuneResourceType(arnStr string) string {
	fields := strings.SplitN(arnStr, ":", common.ARNFieldCount)
	if len(fields) != common.ARNFieldCount {
		return "neptune"
	}

	return common.ResourceTypeFromARN(arnStr, fields[2])
}

// wireTaggingDocDB wires the DocumentDB backend into the Resource Groups Tagging API.
// Every DocumentDB resource kind builds its ARN under the "rds" ARN service --
// clusterARN, instanceARN, subnetGroupARN, clusterParameterGroupARN,
// clusterSnapshotARN, globalClusterARN, and eventSubscriptionARN in
// services/docdb/store.go:232-266 all call arn.Build("rds", ...) -- the same service
// segment wireTaggingRDS below already claims for the separate RDS backend. RDS's own
// AddTagsToResource does not validate that an ARN belongs to a resource it actually
// manages (services/rds/tags.go:4-25 stores blindly for any ARN), and
// resourcegroupstaggingapi's RegisterARNTagger tries taggers in registration order,
// stopping at the first one that reports handled=true. So this is wired ahead of
// wireTaggingRDS in wireResourceGroupsTagging (a naive tagger registered after RDS's
// would never run, since RDS's blind claim always wins first), and its tagger/
// untagger only claim an ARN once docdbBk.HasTaggableResource confirms DocDB itself
// has a matching resource, declining (handled=false) otherwise so RDS's tagger gets a
// turn.
func wireTaggingDocDB(bk resourcegroupstaggingapibackend.StorageBackend, docdbReg service.Registerable) {
	docdbH, ok := docdbReg.(*docdbbackend.Handler)
	if !ok {
		return
	}

	docdbBk := docdbH.Backend
	if docdbBk == nil {
		return
	}

	registerInventoryFn(bk, docdbBk.InventoryResources, arnResourceType("rds"))

	bk.RegisterProvider(func(_ context.Context) []resourcegroupstaggingapibackend.TaggedResource {
		items := docdbBk.TaggedResources()
		out := make([]resourcegroupstaggingapibackend.TaggedResource, 0, len(items))

		for _, item := range items {
			out = append(out, resourcegroupstaggingapibackend.TaggedResource{
				ResourceARN:  item.ARN,
				ResourceType: common.ResourceTypeFromARN(item.ARN, "rds"),
				Tags:         item.Tags,
			})
		}

		return out
	})

	bk.RegisterARNTagger(func(ctx context.Context, arnStr string, newTags map[string]string) (bool, error) {
		if !common.ARNServiceIs(arnStr, "rds") || !docdbBk.HasTaggableResource(ctx, arnStr) {
			return false, nil
		}

		tagList := make([]docdbbackend.Tag, 0, len(newTags))
		for k, v := range newTags {
			tagList = append(tagList, docdbbackend.Tag{Key: k, Value: v})
		}

		return true, docdbBk.AddTagsToResource(ctx, arnStr, tagList)
	})

	bk.RegisterARNUntagger(func(ctx context.Context, arnStr string, keys []string) (bool, error) {
		if !common.ARNServiceIs(arnStr, "rds") || !docdbBk.HasTaggableResource(ctx, arnStr) {
			return false, nil
		}

		docdbBk.RemoveTagsFromResource(ctx, arnStr, keys)

		return true, nil
	})
}

// neptuneOwnsARN reports whether Neptune should claim arnStr for cross-service
// tagging: unconditionally for the "neptune" ARN service (exclusive to Neptune, no
// other wired backend uses it), and only after an ownership check for the "rds" ARN
// service it shares with RDS and DocumentDB. See wireTaggingNeptune.
func neptuneOwnsARN(ctx context.Context, neptuneBk *neptunebackend.InMemoryBackend, arnStr string) bool {
	switch {
	case common.ARNServiceIs(arnStr, "neptune"):
		return true
	case common.ARNServiceIs(arnStr, "rds"):
		return neptuneBk.HasTaggableResource(ctx, arnStr)
	default:
		return false
	}
}

// wireTaggingNeptune wires the Neptune backend into the Resource Groups Tagging API.
// Neptune's single flat tag store spans two ARN services (see neptuneResourceType
// above for the file:line ARN-building evidence): "neptune" for DB clusters and
// instances, which no other wired backend claims, and "rds" for parameter groups,
// subnet groups, and cluster snapshots, which RDS and DocDB also use. The "neptune"
// portion is claimed unconditionally, exactly like every other single-service wiring
// in this file, since common.ARNServiceIs("neptune") alone rules out every other backend. The
// "rds" portion needs the same ownership check as wireTaggingDocDB above and for the
// same reason (RDS's tagger blindly claims any "rds" ARN, and taggers are tried in
// registration order), so this too is wired ahead of wireTaggingRDS and declines
// (handled=false) any "rds" ARN neptuneBk.HasTaggableResource does not recognize.
func wireTaggingNeptune(bk resourcegroupstaggingapibackend.StorageBackend, neptuneReg service.Registerable) {
	neptuneH, ok := neptuneReg.(*neptunebackend.Handler)
	if !ok {
		return
	}

	neptuneBk, ok := neptuneH.Backend.(*neptunebackend.InMemoryBackend)
	if !ok {
		return
	}

	registerInventoryFn(bk, neptuneBk.InventoryResources, neptuneResourceType)

	bk.RegisterProvider(func(_ context.Context) []resourcegroupstaggingapibackend.TaggedResource {
		items := neptuneBk.TaggedResources()
		out := make([]resourcegroupstaggingapibackend.TaggedResource, 0, len(items))

		for _, item := range items {
			out = append(out, resourcegroupstaggingapibackend.TaggedResource{
				ResourceARN:  item.ARN,
				ResourceType: neptuneResourceType(item.ARN),
				Tags:         item.Tags,
			})
		}

		return out
	})

	bk.RegisterARNTagger(func(ctx context.Context, arnStr string, newTags map[string]string) (bool, error) {
		if !neptuneOwnsARN(ctx, neptuneBk, arnStr) {
			return false, nil
		}

		tagList := make([]neptunebackend.Tag, 0, len(newTags))
		for k, v := range newTags {
			tagList = append(tagList, neptunebackend.Tag{Key: k, Value: v})
		}

		return true, neptuneBk.AddTagsToResource(ctx, arnStr, tagList)
	})

	bk.RegisterARNUntagger(func(ctx context.Context, arnStr string, keys []string) (bool, error) {
		if !neptuneOwnsARN(ctx, neptuneBk, arnStr) {
			return false, nil
		}

		return true, neptuneBk.RemoveTagsFromResource(ctx, arnStr, keys)
	})
}

// wireTaggingRDS wires the RDS backend into the Resource Groups Tagging API. RDS keeps
// tags for every resource kind it supports (DB instances, clusters, snapshots,
// parameter groups, and more) in one flat ARN-keyed map, so common.ResourceTypeFromARN derives
// the per-resource type. AddTagsToResource/RemoveTagsFromResource take []Tag rather
// than a bare map and return no error, so this adapts them to the
// wireTaggingARNResources (arn, map) error shape.
func wireTaggingRDS(bk resourcegroupstaggingapibackend.StorageBackend, rdsReg service.Registerable) {
	rdsH, ok := rdsReg.(*rdsbackend.Handler)
	if !ok {
		return
	}

	rdsBk := rdsH.Backend
	if rdsBk == nil {
		return
	}

	wireTaggingARNResources(
		bk, "rds",
		func(arn string) string { return common.ResourceTypeFromARN(arn, "rds") },
		func() []common.TaggedARNEntry { return taggedEntries(rdsBk.TaggedResources()) },
		func(ctx context.Context) []common.TaggedARNEntry {
			return taggedEntries(rdsH.BackendFor(awsmeta.Region(ctx)).InventoryResources())
		},
		func(arn string, newTags map[string]string) error {
			tagList := make([]rdsbackend.Tag, 0, len(newTags))
			for k, v := range newTags {
				tagList = append(tagList, rdsbackend.Tag{Key: k, Value: v})
			}

			rdsBk.AddTagsToResource(arn, tagList)

			return nil
		},
		func(arn string, keys []string) error {
			rdsBk.RemoveTagsFromResource(arn, keys)

			return nil
		},
	)
}

// wireTaggingElastiCache wires the ElastiCache backend into the Resource Groups
// Tagging API. ElastiCache keeps tags for every resource kind it supports (clusters,
// replication groups, parameter groups, snapshots, security groups, global replication
// groups, subnet groups, serverless caches, users, user groups) behind one
// collectTagCandidatesLocked lookup, so common.ResourceTypeFromARN derives the per-resource
// type. AddTagsToResource/RemoveTagsFromResource take a context, so this uses
// wireTaggingCtxARNResources rather than the ctx-dropping wireTaggingARNResources
// helper.
func wireTaggingElastiCache(bk resourcegroupstaggingapibackend.StorageBackend, ecReg service.Registerable) {
	ecH, ok := ecReg.(*elasticachebackend.Handler)
	if !ok {
		return
	}

	ecBk, ok := ecH.Backend.(*elasticachebackend.InMemoryBackend)
	if !ok {
		return
	}

	wireTaggingCtxARNResources(
		bk, "elasticache",
		func(arn string) string { return common.ResourceTypeFromARN(arn, "elasticache") },
		func() []common.TaggedARNEntry { return taggedEntries(ecBk.TaggedResources()) },
		func(_ context.Context) []common.TaggedARNEntry { return taggedEntries(ecBk.InventoryResources()) },
		ecBk.AddTagsToResource,
		ecBk.RemoveTagsFromResource,
	)
}

// redshiftClusterARNFieldCount is the number of colon-delimited fields in a
// well-formed Redshift cluster ARN: "arn:partition:redshift:region:account:cluster:id".
const redshiftClusterARNFieldCount = 7

// redshiftClusterIDFromARN extracts the cluster identifier from a Redshift cluster
// ARN. wireTaggingRedshift's tagger/untagger need this because
// CreateTags/DeleteTags (services/redshift/tags.go) take the bare cluster identifier,
// not an ARN -- see wireTaggingRedshift's doc comment.
func redshiftClusterIDFromARN(arnStr string) (string, bool) {
	parts := strings.SplitN(arnStr, ":", redshiftClusterARNFieldCount)
	if len(parts) != redshiftClusterARNFieldCount || parts[5] != "cluster" {
		return "", false
	}

	return parts[6], true
}

// wireTaggingRedshift wires the Redshift backend into the Resource Groups Tagging
// API. Redshift's own CreateTags/DeleteTags/DescribeTags (services/redshift/tags.go)
// only ever manage cluster tags -- DescribeTags walks b.clusters.All() exclusively,
// per its own doc comment -- and, unlike every other resource wired in this file,
// take a bare cluster identifier rather than an ARN: the handler layer
// (services/redshift/handler_tags.go's handleCreateTags/handleDeleteTags) passes
// ResourceName straight through uninterpreted, so a full ARN would silently look up
// nothing. Cluster ARNs are not built anywhere in this package (Cluster has no ARN
// field of its own; only DescribeTags' request handler
// (handler_tags.go:50's ":cluster:"+clusterID suffix check) encodes the expected
// shape), so this reconstructs it the same way:
// "arn:aws:redshift:{region}:{account}:cluster:{id}". redshift-serverless resources
// (workgroups, namespaces, snapshots, usage limits) use a different ARN service
// ("redshift-serverless", see services/redshift/serverless_workgroups.go:38 and
// siblings) and are not reachable through this same tagging surface, so they are out
// of scope here.
func wireTaggingRedshift(bk resourcegroupstaggingapibackend.StorageBackend, redshiftReg service.Registerable) {
	redshiftH, ok := redshiftReg.(*redshiftbackend.Handler)
	if !ok {
		return
	}

	wireRegionalTagging(bk, regionalTagSpec[*redshiftbackend.InMemoryBackend]{
		arnService:     "redshift",
		resourceTypeOf: constantResourceType("redshift:cluster"),
		backendFor: regionalBackendFor[*redshiftbackend.InMemoryBackend](
			func(region string) any { return redshiftH.BackendFor(region) }),
		list:      redshiftTaggedClusters,
		inventory: redshiftInventoryClusters,
		tag: func(b *redshiftbackend.InMemoryBackend, _ context.Context, arnStr string, tags map[string]string) error {
			id, parsed := redshiftClusterIDFromARN(arnStr)
			if !parsed {
				return fmt.Errorf("%w: malformed Redshift cluster ARN: %s", redshiftbackend.ErrClusterNotFound, arnStr)
			}

			return b.CreateTags(id, tags)
		},
		untag: func(b *redshiftbackend.InMemoryBackend, _ context.Context, arnStr string, keys []string) error {
			id, parsed := redshiftClusterIDFromARN(arnStr)
			if !parsed {
				return fmt.Errorf("%w: malformed Redshift cluster ARN: %s", redshiftbackend.ErrClusterNotFound, arnStr)
			}

			return b.DeleteTags(id, keys)
		},
	})
}

func redshiftTaggedClusters(b *redshiftbackend.InMemoryBackend) []common.TaggedARNEntry {
	return redshiftClusterEntries(b, true)
}

func redshiftInventoryClusters(b *redshiftbackend.InMemoryBackend) []common.TaggedARNEntry {
	return redshiftClusterEntries(b, false)
}

func redshiftClusterEntries(b *redshiftbackend.InMemoryBackend, taggedOnly bool) []common.TaggedARNEntry {
	all := b.DescribeTags()
	out := make([]common.TaggedARNEntry, 0, len(all))

	for clusterID, tagMap := range all {
		if taggedOnly && len(tagMap) == 0 {
			continue
		}

		out = append(out, common.TaggedARNEntry{
			ARN:  arn.Build("redshift", b.Region(), b.AccountID(), "cluster:"+clusterID),
			Tags: tagMap,
		})
	}

	return out
}

// firehoseStreamNameFromARN extracts the delivery stream name from a Firehose ARN
// ("arn:partition:firehose:region:account:deliverystream/name"). Needed because
// TagDeliveryStream/UntagDeliveryStream/ListTagsForDeliveryStream (services/firehose/
// tags.go) take the bare stream name, not an ARN.
func firehoseStreamNameFromARN(arnStr string) (string, bool) {
	const firehoseARNFieldCount = 6

	parts := strings.SplitN(arnStr, ":", firehoseARNFieldCount)
	if len(parts) != firehoseARNFieldCount {
		return "", false
	}

	name, ok := strings.CutPrefix(parts[firehoseARNFieldCount-1], "deliverystream/")
	if !ok {
		return "", false
	}

	return name, true
}

// wireTaggingFirehose wires the Firehose backend into the Resource Groups Tagging
// API. Delivery stream ARNs use the "firehose" ARN service and a "deliverystream/"
// resource prefix (services/firehose/delivery_streams.go:65's
// arn.Build("firehose", region, b.accountID, "deliverystream/"+input.Name) call),
// matching the package name -- no collision with any other wired service. TagDeliveryStream/
// UntagDeliveryStream/ListTagsForDeliveryStream take the bare stream name rather than
// an ARN, so firehoseStreamNameFromARN above recovers it.
func wireTaggingFirehose(bk resourcegroupstaggingapibackend.StorageBackend, firehoseReg service.Registerable) {
	firehoseH, ok := firehoseReg.(*firehosebackend.Handler)
	if !ok {
		return
	}

	firehoseBk, ok := firehoseH.Backend.(*firehosebackend.InMemoryBackend)
	if !ok {
		return
	}

	wireTaggingCtxARNResources(
		bk, "firehose",
		constantResourceType("firehose:deliverystream"),
		func() []common.TaggedARNEntry { return taggedEntries(firehoseBk.TaggedResources()) },
		func(_ context.Context) []common.TaggedARNEntry { return taggedEntries(firehoseBk.InventoryResources()) },
		func(ctx context.Context, arnStr string, newTags map[string]string) error {
			name, parsed := firehoseStreamNameFromARN(arnStr)
			if !parsed {
				return fmt.Errorf("%w: malformed Firehose delivery stream ARN: %s", firehosebackend.ErrNotFound, arnStr)
			}

			return firehoseBk.TagDeliveryStream(ctx, name, newTags)
		},
		func(ctx context.Context, arnStr string, keys []string) error {
			name, parsed := firehoseStreamNameFromARN(arnStr)
			if !parsed {
				return fmt.Errorf("%w: malformed Firehose delivery stream ARN: %s", firehosebackend.ErrNotFound, arnStr)
			}

			return firehoseBk.UntagDeliveryStream(ctx, name, keys)
		},
	)
}

// wireTaggingOpenSearch wires the OpenSearch backend into the Resource Groups
// Tagging API. AddTags/RemoveTags/ListTags (services/opensearch/tags.go) only ever
// manage domain tags (both look up exclusively via findDomainByARN), and domain ARNs
// use the "es" ARN service -- not "opensearch" -- per
// services/opensearch/domains.go:32's arn.Build("es", b.region, b.accountID,
// "domain/"+input.Name) call (OpenSearch Service domains keep the legacy
// Elasticsearch Service ARN namespace in real AWS too). Applications and direct-query
// data sources use "opensearch" (data_sources.go:75, applications.go:33) but have no
// AddTags/RemoveTags path in this backend, so they are out of scope here.
func wireTaggingOpenSearch(bk resourcegroupstaggingapibackend.StorageBackend, osReg service.Registerable) {
	osH, ok := osReg.(*opensearchbackend.Handler)
	if !ok {
		return
	}

	wireRegionalTagging(bk, regionalTagSpec[*opensearchbackend.InMemoryBackend]{
		arnService:     "es",
		resourceTypeOf: constantResourceType("es:domain"),
		backendFor: regionalBackendFor[*opensearchbackend.InMemoryBackend](
			func(region string) any { return osH.BackendFor(region) }),
		list:      openSearchTaggedDomains,
		inventory: openSearchInventoryDomains,
		tag: func(b *opensearchbackend.InMemoryBackend, _ context.Context, arnStr string, tags map[string]string) error {
			return b.AddTags(arnStr, tags)
		},
		untag: func(b *opensearchbackend.InMemoryBackend, _ context.Context, arnStr string, keys []string) error {
			return b.RemoveTags(arnStr, keys)
		},
	})
}

func openSearchTaggedDomains(b *opensearchbackend.InMemoryBackend) []common.TaggedARNEntry {
	return openSearchDomainEntries(b, true)
}

func openSearchInventoryDomains(b *opensearchbackend.InMemoryBackend) []common.TaggedARNEntry {
	return openSearchDomainEntries(b, false)
}

func openSearchDomainEntries(b *opensearchbackend.InMemoryBackend, taggedOnly bool) []common.TaggedARNEntry {
	domains, err := b.DescribeDomains(nil)
	if err != nil {
		return nil
	}

	out := make([]common.TaggedARNEntry, 0, len(domains))

	for _, d := range domains {
		empty := d.Tags == nil || d.Tags.Len() == 0
		if taggedOnly && empty {
			continue
		}

		entry := common.TaggedARNEntry{ARN: d.ARN}
		if !empty {
			entry.Tags = d.Tags.Clone()
		}

		out = append(out, entry)
	}

	return out
}

// wireTaggingMQ wires the Amazon MQ backend into the Resource Groups Tagging API. MQ
// keeps tags for both resource kinds it supports (brokers and configurations) in one
// flat ARN-keyed map (services/mq/tags.go), and both use the "mq" ARN service
// (services/mq/brokers.go:170, configurations.go:101), matching the package name --
// no collision with any other wired service. common.ResourceTypeFromARN derives the
// per-resource type ("mq:broker" or "mq:configuration") from each ARN's own resource
// segment.
func wireTaggingMQ(bk resourcegroupstaggingapibackend.StorageBackend, mqReg service.Registerable) {
	mqH, ok := mqReg.(*mqbackend.Handler)
	if !ok {
		return
	}

	wireRegionalTagging(bk, regionalTagSpec[*mqbackend.InMemoryBackend]{
		arnService:     "mq",
		resourceTypeOf: arnResourceType("mq"),
		backendFor: regionalBackendFor[*mqbackend.InMemoryBackend](
			func(region string) any { return mqH.BackendFor(region) }),
		list: func(b *mqbackend.InMemoryBackend) []common.TaggedARNEntry { return taggedEntries(b.TaggedResources()) },
		inventory: func(b *mqbackend.InMemoryBackend) []common.TaggedARNEntry {
			return taggedEntries(b.InventoryResources())
		},
		tag: func(b *mqbackend.InMemoryBackend, _ context.Context, arn string, tags map[string]string) error {
			return b.CreateTags(arn, tags)
		},
		untag: func(b *mqbackend.InMemoryBackend, _ context.Context, arn string, keys []string) error {
			return b.DeleteTags(arn, keys)
		},
	})
}

// wireTaggingEMR wires the EMR backend into the Resource Groups Tagging API. EMR
// ARNs use the "elasticmapreduce" ARN service, not "emr"
// (services/emr/clusters.go:207's arn.Build("elasticmapreduce", region, b.accountID,
// "cluster/"+id) call and studios.go:253's matching "studio/"+id call).
// AddTags/RemoveTags (services/emr/tags.go) accept either a cluster identifier or a
// studio ID/ARN and take a context, so this uses wireTaggingCtxARNResources.
func wireTaggingEMR(bk resourcegroupstaggingapibackend.StorageBackend, emrReg service.Registerable) {
	emrH, ok := emrReg.(*emrbackend.Handler)
	if !ok {
		return
	}

	emrBk := emrH.Backend
	if emrBk == nil {
		return
	}

	wireTaggingCtxARNResources(
		bk, "elasticmapreduce",
		func(arnStr string) string { return common.ResourceTypeFromARN(arnStr, "elasticmapreduce") },
		func() []common.TaggedARNEntry { return taggedEntries(emrBk.TaggedResources()) },
		func(_ context.Context) []common.TaggedARNEntry { return taggedEntries(emrBk.InventoryResources()) },
		func(ctx context.Context, arnStr string, newTags map[string]string) error {
			tagList := make([]emrbackend.Tag, 0, len(newTags))
			for k, v := range newTags {
				tagList = append(tagList, emrbackend.Tag{Key: k, Value: v})
			}

			return emrBk.AddTags(ctx, arnStr, tagList)
		},
		emrBk.RemoveTags,
	)
}

// wireTaggingGrafana wires the Amazon Managed Grafana backend into the
// Resource Groups Tagging API. Grafana has exactly one taggable resource
// kind (workspaces), so its resource type is a constant rather than parsed
// per-ARN -- see grafana.InMemoryBackend.WorkspaceARN's doc comment for how
// the "grafana" ARN service and "/workspaces/{id}" resource segment were
// verified (terraform-provider-aws's workspaceARN helper, since the SDK
// itself never emits a workspace ARN on any of its 25 operations).
func wireTaggingGrafana(bk resourcegroupstaggingapibackend.StorageBackend, grafanaReg service.Registerable) {
	h, ok := grafanaReg.(*grafanabackend.Handler)
	if !ok {
		return
	}

	wireRegionalTagging(bk, regionalTagSpec[*grafanabackend.InMemoryBackend]{
		arnService:     "grafana",
		resourceTypeOf: constantResourceType("grafana:workspace"),
		backendFor:     h.BackendFor,
		list: func(b *grafanabackend.InMemoryBackend) []common.TaggedARNEntry {
			return taggedEntries(b.TaggedResources())
		},
		inventory: func(b *grafanabackend.InMemoryBackend) []common.TaggedARNEntry {
			return taggedEntries(b.InventoryResources())
		},
		tag:   (*grafanabackend.InMemoryBackend).TagResource,
		untag: (*grafanabackend.InMemoryBackend).UntagResource,
	})
}

// wireTaggingOutposts wires the AWS Outposts backend into the Resource Groups
// Tagging API. Unlike Grafana (one taggable resource kind), Outposts has TWO:
// Outpost.Tags and Site.Tags share the same generic ResourceArn-keyed
// TagResource/UntagResource/ListTagsForResource surface (there is no
// dedicated tag API for Sites -- see services/outposts/PARITY.md's "families:
// tagging" note), so common.ResourceTypeFromARN (rather than a single
// constantResourceType) derives "outposts:outpost" or "outposts:site" from
// each ARN's own resource segment. The "outposts" ARN service segment is
// confirmed (not one of the seven service-name mismatches the broader
// campaign found) via in-repo test fixtures in services/ec2 and
// services/route53resolver -- see services/outposts/PARITY.md's ARN section.
func wireTaggingOutposts(bk resourcegroupstaggingapibackend.StorageBackend, outpostsReg service.Registerable) {
	h, ok := outpostsReg.(*outpostsbackend.Handler)
	if !ok {
		return
	}

	wireRegionalTagging(bk, regionalTagSpec[*outpostsbackend.InMemoryBackend]{
		arnService:     "outposts",
		resourceTypeOf: arnResourceType("outposts"),
		backendFor:     h.BackendFor,
		list: func(b *outpostsbackend.InMemoryBackend) []common.TaggedARNEntry {
			return taggedEntries(b.TaggedResources())
		},
		inventory: func(b *outpostsbackend.InMemoryBackend) []common.TaggedARNEntry {
			return taggedEntries(b.InventoryResources())
		},
		tag:   (*outpostsbackend.InMemoryBackend).TagResource,
		untag: (*outpostsbackend.InMemoryBackend).UntagResource,
	})
}

// wireTaggingResilienceHub wires the AWS Resilience Hub backend into the
// Resource Groups Tagging API. Like Outposts (two taggable resource kinds),
// Resilience Hub has THREE: App, ResiliencyPolicy, and AppAssessment all
// share the same generic ResourceArn-keyed TagResource/UntagResource/
// ListTagsForResource surface (confirmed from every ARN-bearing field's own
// doc comment in aws-sdk-go-v2/service/resiliencehub/types/types.go -- see
// services/resiliencehub/PARITY.md's tagging section), so common.ResourceTypeFromARN
// derives "resiliencehub:app", "resiliencehub:resiliency-policy", or
// "resiliencehub:app-assessment" from each ARN's own resource segment rather
// than hand-writing one wiring function per kind. The "resiliencehub" ARN
// service segment is confirmed directly from those doc comments, not one of
// the seven service-name-mismatch cases the broader campaign found.
func wireTaggingResilienceHub(
	bk resourcegroupstaggingapibackend.StorageBackend,
	resiliencehubReg service.Registerable,
) {
	h, ok := resiliencehubReg.(*resiliencehubbackend.Handler)
	if !ok {
		return
	}

	wireRegionalTagging(bk, regionalTagSpec[*resiliencehubbackend.InMemoryBackend]{
		arnService:     "resiliencehub",
		resourceTypeOf: arnResourceType("resiliencehub"),
		backendFor:     h.BackendFor,
		list: func(b *resiliencehubbackend.InMemoryBackend) []common.TaggedARNEntry {
			return taggedEntries(b.TaggedResources())
		},
		inventory: func(b *resiliencehubbackend.InMemoryBackend) []common.TaggedARNEntry {
			return taggedEntries(b.InventoryResources())
		},
		tag:   (*resiliencehubbackend.InMemoryBackend).TagResource,
		untag: (*resiliencehubbackend.InMemoryBackend).UntagResource,
	})
}

// wireTaggingDirectConnect wires the AWS Direct Connect backend into the
// Resource Groups Tagging API. FIVE taggable resource kinds share the one
// "directconnect" ARN namespace -- Connection ("dxcon/"), Lag ("dxlag/"),
// Interconnect (reuses "dxcon/", UNCONFIRMED per PARITY.md),
// VirtualInterface ("dxvif/"), and DirectConnectGateway ("dx-gateway/", a
// GLOBAL ARN with no region segment -- see pkgs/arn.BuildGlobal) -- so this
// uses common.ResourceTypeFromARN's multi-kind dispatch (the same pattern
// wireTaggingOutposts/wireTaggingResilienceHub use for their own two/three
// kinds) rather than one wiring function per kind.
func wireTaggingDirectConnect(
	bk resourcegroupstaggingapibackend.StorageBackend,
	directconnectReg service.Registerable,
) {
	h, ok := directconnectReg.(*directconnectbackend.Handler)
	if !ok {
		return
	}

	wireRegionalTagging(bk, regionalTagSpec[*directconnectbackend.InMemoryBackend]{
		arnService:     "directconnect",
		resourceTypeOf: arnResourceType("directconnect"),
		backendFor:     h.BackendFor,
		list: func(b *directconnectbackend.InMemoryBackend) []common.TaggedARNEntry {
			return taggedEntries(b.TaggedResources())
		},
		inventory: func(b *directconnectbackend.InMemoryBackend) []common.TaggedARNEntry {
			return taggedEntries(b.InventoryResources())
		},
		tag:   (*directconnectbackend.InMemoryBackend).TagResource,
		untag: (*directconnectbackend.InMemoryBackend).UntagResource,
	})
}

// wireTaggingMGN wires the AWS Application Migration Service backend into the
// Resource Groups Tagging API. 12 taggable resource kinds share the one "mgn"
// ARN namespace (Application, Wave, SourceServer, Job, Connector,
// VcenterClient, LaunchConfigurationTemplate, ReplicationConfigurationTemplate,
// ExportTask, ImportTask, NetworkMigrationDefinition, NetworkMigrationExecution
// -- richer than directconnect's 5 or outposts'/resiliencehub's 2/3), so this
// uses common.ResourceTypeFromARN's multi-kind dispatch, same as
// wireTaggingDirectConnect above.
func wireTaggingMGN(
	bk resourcegroupstaggingapibackend.StorageBackend,
	mgnReg service.Registerable,
) {
	h, ok := mgnReg.(*mgnbackend.Handler)
	if !ok {
		return
	}

	wireRegionalTagging(bk, regionalTagSpec[*mgnbackend.InMemoryBackend]{
		arnService:     "mgn",
		resourceTypeOf: arnResourceType("mgn"),
		backendFor:     h.BackendFor,
		list: func(b *mgnbackend.InMemoryBackend) []common.TaggedARNEntry {
			return taggedEntries(b.TaggedResources())
		},
		inventory: func(b *mgnbackend.InMemoryBackend) []common.TaggedARNEntry {
			return taggedEntries(b.InventoryResources())
		},
		tag:   (*mgnbackend.InMemoryBackend).TagResource,
		untag: (*mgnbackend.InMemoryBackend).UntagResource,
	})
}

// wireTaggingNetworkManager wires the AWS Network Manager backend into the
// Resource Groups Tagging API. 9 taggable resource kinds
// (global-network/site/device/link/connection/connect-peer/core-network/
// peering/attachment) share the one "networkmanager" ARN namespace -- all 9
// GLOBAL ARNs with no region segment (confirmed from AWS's own IAM Service
// Authorization Reference, see services/networkmanager/PARITY.md) -- so this
// uses common.ResourceTypeFromARN's multi-kind dispatch, same as wireTaggingMGN/
// wireTaggingDirectConnect above. Unlike mgn, NetworkManager's
// TagResource/UntagResource take no context.Context parameter, so this uses
// wireTaggingARNResources rather than wireTaggingCtxARNResources.
func wireTaggingNetworkManager(
	bk resourcegroupstaggingapibackend.StorageBackend,
	networkmanagerReg service.Registerable,
) {
	networkmanagerH, ok := networkmanagerReg.(*networkmanagerbackend.Handler)
	if !ok {
		return
	}

	networkmanagerBk := networkmanagerH.Backend
	if networkmanagerBk == nil {
		return
	}

	wireTaggingARNResources(
		bk, "networkmanager",
		func(arn string) string { return common.ResourceTypeFromARN(arn, "networkmanager") },
		func() []common.TaggedARNEntry { return taggedEntries(networkmanagerBk.TaggedResources()) },
		func(_ context.Context) []common.TaggedARNEntry {
			return taggedEntries(networkmanagerBk.InventoryResources())
		},
		networkmanagerBk.TagResource,
		networkmanagerBk.UntagResource,
	)
}

// wireTaggingLightsail wires the Amazon Lightsail backend into the Resource
// Groups Tagging API. 16 of Lightsail's 20 ResourceType kinds carry a Tags
// field and share the one "lightsail" ARN namespace (see
// services/lightsail/tagging_vpc_misc.go's tagsNotSupportedKinds for the 4
// that do not: StaticIp, PeeredVpc, ExportSnapshotRecord,
// CloudFormationStackRecord). Lightsail's OWN wire-level TagResource/
// UntagResource ops are ResourceName-first (ResourceArn merely optional) --
// the reverse of resourceGroupsTagging's ARN-first convention every other
// wired service here follows (PARITY.md 5.1) -- so this uses the backend's
// TagResourceByARN/UntagResourceByARN adapters (services/lightsail/
// tagging_vpc_misc.go), which resolve an ARN back to the ResourceName the
// real op needs before delegating to the same resolution path, rather than
// wireTaggingCtxARNResources/wireTaggingARNResources needing a
// name-first variant of their own.
func wireTaggingLightsail(bk resourcegroupstaggingapibackend.StorageBackend, lightsailReg service.Registerable) {
	h, ok := lightsailReg.(*lightsailbackend.Handler)
	if !ok {
		return
	}

	wireRegionalTagging(bk, regionalTagSpec[*lightsailbackend.InMemoryBackend]{
		arnService:     "lightsail",
		resourceTypeOf: arnResourceType("lightsail"),
		backendFor: regionalBackendFor[*lightsailbackend.InMemoryBackend](
			func(r string) any { return h.RegionHandler(r).Backend }),
		list: func(b *lightsailbackend.InMemoryBackend) []common.TaggedARNEntry {
			return taggedEntries(b.TaggedResources())
		},
		inventory: func(b *lightsailbackend.InMemoryBackend) []common.TaggedARNEntry {
			return taggedEntries(b.InventoryResources())
		},
		tag: func(b *lightsailbackend.InMemoryBackend, _ context.Context, arn string, t map[string]string) error {
			return b.TagResourceByARN(arn, t)
		},
		untag: func(b *lightsailbackend.InMemoryBackend, _ context.Context, arn string, k []string) error {
			return b.UntagResourceByARN(arn, k)
		},
	})
}

// wireTaggingCloudWatchLogs wires the CloudWatch Logs backend into the Resource
// Groups Tagging API. Unlike every other service wired in this file, CloudWatch
// Logs' tag store (h.tags/h.tagsMu) lives on the *Handler itself, not on a Backend --
// see services/cloudwatchlogs/handler.go:29-30 -- so this operates on the Handler
// directly rather than digging into a Backend field. Log group ARNs (and every other
// taggable CloudWatch Logs ARN kind: deliveries, log-anomaly-detectors, lookup
// tables, log streams) use the "logs" ARN service, not "cloudwatchlogs"
// (services/cloudwatchlogs/log_groups.go:22's arn.Build("logs", region, b.accountID,
// "log-group:"+name) call and its siblings in deliveries.go:37, anomaly_detectors.go:47,
// lookup_tables.go:46, log_streams.go:14). The generic "TagResource"/"UntagResource"/
// "ListTagsForResource" actions (handler_tags.go) already key h.tags by the full ARN
// exactly as passed in, so TagResource/UntagResource/GetTagsForResource/
// TaggedResources (added alongside those actions) need no ARN parsing at all.
func wireTaggingCloudWatchLogs(bk resourcegroupstaggingapibackend.StorageBackend, cwlReg service.Registerable) {
	cwlH, ok := cwlReg.(*cwlogsbackend.Handler)
	if !ok {
		return
	}

	wireTaggingARNResources(
		bk, "logs",
		func(arnStr string) string { return common.ResourceTypeFromARN(arnStr, "logs") },
		func() []common.TaggedARNEntry { return taggedEntries(cwlH.TaggedResources()) },
		func(ctx context.Context) []common.TaggedARNEntry { return taggedEntries(cwlH.InventoryResources(ctx)) },
		func(arnStr string, newTags map[string]string) error {
			cwlH.TagResource(arnStr, newTags)

			return nil
		},
		func(arnStr string, keys []string) error {
			cwlH.UntagResource(arnStr, keys)

			return nil
		},
	)
}

// wireTaggingSageMaker wires the SageMaker backend into the Resource Groups Tagging
// API. Every SageMaker ARN this backend builds uses the "sagemaker" ARN service
// (e.g. services/sagemaker/endpoints.go:145, algorithms.go:47, and the many other
// arn.Build("sagemaker", ...) call sites across the package), matching the package
// name -- no collision with any other wired service. AddTags/DeleteTags
// (services/sagemaker/tags.go) already dispatch across every taggable resource kind
// (models, endpoint configs, endpoints, training jobs, notebook instances,
// hyperparameter tuning jobs, actions, algorithms, clusters, model packages,
// processing jobs, transform jobs, domains, feature groups, pipelines, experiments,
// trials, trial components -- see TaggedResources' doc comment for the authoritative
// list) purely by ARN with no resource-kind-specific plumbing needed here, and take a
// context, so this uses wireTaggingCtxARNResources.
func wireTaggingSageMaker(bk resourcegroupstaggingapibackend.StorageBackend, smReg service.Registerable) {
	smH, ok := smReg.(*sagemakerbackend.Handler)
	if !ok {
		return
	}

	smBk := smH.Backend
	if smBk == nil {
		return
	}

	wireTaggingCtxARNResources(
		bk, "sagemaker",
		func(arnStr string) string { return common.ResourceTypeFromARN(arnStr, "sagemaker") },
		func() []common.TaggedARNEntry { return taggedEntries(smBk.TaggedResources()) },
		func(_ context.Context) []common.TaggedARNEntry { return taggedEntries(smBk.InventoryResources()) },
		smBk.AddTags,
		smBk.DeleteTags,
	)
}
