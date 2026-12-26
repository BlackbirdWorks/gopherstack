package app

import (
	"context"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbsdktypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/gopherstack/pkgs/service"
	ddbbackend "github.com/blackbirdworks/gopherstack/services/dynamodb"
	organizationsbackend "github.com/blackbirdworks/gopherstack/services/organizations"
	resourcegroupstaggingapibackend "github.com/blackbirdworks/gopherstack/services/resourcegroupstaggingapi"
)

// arnServiceIs returns true if the ARN's service segment (the third colon-delimited field)
// matches the given service name exactly. This is more precise than a substring search since
// ARN format is "arn:aws:SERVICE:REGION:ACCOUNT:RESOURCE".
func arnServiceIs(a, serviceName string) bool {
	// Fast path: ARN must start with "arn:aws:" (or "arn:aws-cn:", "arn:aws-us-gov:", etc.)
	// We split on ":" up to 3 parts to extract just the service field.
	start := strings.Index(a, ":")
	if start < 0 {
		return false
	}

	start++ // skip past first ":"

	next := strings.Index(a[start:], ":")
	if next < 0 {
		return false
	}

	start += next + 1 // skip past second ":"

	end := strings.Index(a[start:], ":")
	if end < 0 {
		return false
	}

	return a[start:start+end] == serviceName
}

// registerTaggingService wires a single service's provider, ARN tagger, and ARN untagger into
// the Resource Groups Tagging API backend. arnService is the AWS service name used to match
// the service segment of an ARN (e.g., "sqs", "sns", "lambda").
func registerTaggingService(
	bk resourcegroupstaggingapibackend.StorageBackend,
	provider resourcegroupstaggingapibackend.ResourceProvider,
	arnService string,
	tagger func(context.Context, string, map[string]string) error,
	untagger func(context.Context, string, []string) error,
) {
	bk.RegisterProvider(provider)
	bk.RegisterARNTagger(func(ctx context.Context, arn string, newTags map[string]string) (bool, error) {
		if !arnServiceIs(arn, arnService) {
			return false, nil
		}

		return true, tagger(ctx, arn, newTags)
	})
	bk.RegisterARNUntagger(func(ctx context.Context, arn string, keys []string) (bool, error) {
		if !arnServiceIs(arn, arnService) {
			return false, nil
		}

		return true, untagger(ctx, arn, keys)
	})
}

// wireResourceGroupsTagging connects the Resource Groups Tagging API backend to all
// service backends so that GetResources, GetTagKeys, GetTagValues, TagResources, and
// UntagResources work cross-service.
//
// Coverage note (bd: gopherstack-3xne, gopherstack-7rsk, gopherstack-no6n, gopherstack-91e0,
// gopherstack-8kco, gopherstack-pdqm): of the ~90 gopherstack services with native tagging
// support, this wires 99 (dynamodb, sqs, sns, lambda, kms, secretsmanager, ecs, athena, glue,
// ecr, kinesis, stepfunctions, cloudfront, eks, batch, wafv2, backup, efs, docdb, neptune, rds,
// elasticache, redshift, sagemaker, firehose, opensearch, cloudwatchlogs, mq, emr, grafana,
// outposts, resiliencehub, directconnect, mgn, networkmanager, lightsail, dax,
// detective, guardduty, transfer, cognitoidp, appconfig, codecommit,
// servicediscovery, memorydb, accessanalyzer, dlm, ce, mediapackage, swf, fis,
// codeconnections, mediastore, mwaa, pipes, macie2, managedblockchain, mediaconvert,
// datasync, codedeploy, inspector2, ram, rekognition, translate, appstream,
// mediatailor, vpclattice, codepipeline, kinesisanalyticsv2, opsworks, comprehend,
// shield, transcribe, verifiedpermissions, waf, securityhub, apprunner,
// route53resolver, timestreamwrite, s3tables, s3, s3control, workmail, pinpoint,
// applicationautoscaling, codeartifact, cleanrooms, appmesh, personalize, sesv2,
// xray, awsconfig, scheduler, appsync, emrserverless, acm, ssoadmin, apigateway,
// organizations). s3control is wired
// only for the resource kinds taggable through its generic TagResource/UntagResource/
// ListTagsForResource ops (access points, Object Lambda access points, multi-region access
// points, access grants) -- see wireTaggingS3Control's doc comment for why batch job tags,
// Storage Lens configuration tags, and Outposts bucket tags (each a separate real store
// behind its own dedicated AWS op) are out of scope. emrserverless is wired only for
// applications and job runs -- see wireTaggingEmrServerless's doc comment for why sessions
// are out of scope. acm additionally covers acme-endpoint, acme-external-account-binding,
// and acme-domain-validation resources alongside certificates -- see wireTaggingACM's doc
// comment for why acme-account is excluded. organizations is wired only for account, root,
// OU, and policy -- see wireTaggingOrganizations's doc comment for why the organization
// resource itself is excluded. The rest remain unwired -- see PARITY.md's gaps
// section for the honest remaining list and why a few (notably codebuild, whose real API has
// no TagResource/CreateTags-style mutation call at
// all -- tags are set only via CreateProject/UpdateProject/CreateFleet/UpdateFleet/
// CreateReportGroup request bodies; and forecast, whose only resource-creation path is an
// unexported backend method reachable solely through its own JSON operation dispatch) need
// more than this dispatch shape supports today.
//
// byName supplies every dependency by service.Registerable.Name() (e.g. byName["DynamoDB"])
// rather than one parameter per service: the wired-service count keeps growing, and a
// positional parameter list that size (20+ and climbing) is worse to read and extend than
// one map lookup per wireTaggingXxx call below.
func wireResourceGroupsTagging(taggingReg service.Registerable, byName map[string]service.Registerable) {
	taggingH, ok := taggingReg.(*resourcegroupstaggingapibackend.Handler)
	if !ok {
		return
	}

	bk := taggingH.Backend

	wireResourceGroupsTaggingCore(bk, byName)
	wireResourceGroupsTaggingData(bk, byName)
	wireResourceGroupsTaggingInfra(bk, byName)
	wireResourceGroupsTaggingMisc(bk, byName)
	wireResourceGroupsTaggingApps(bk, byName)
	wireResourceGroupsTaggingExtra(bk, byName)
	wireResourceGroupsTaggingSweep5(bk, byName)
	wireResourceGroupsTaggingSweep6(bk, byName)
	wireResourceGroupsTaggingSweep7(bk, byName)
	wireResourceGroupsTaggingPolicy(bk, byName["Organizations"])
}

// wireResourceGroupsTaggingPolicy registers Organizations' effective TAG_POLICY
// document as the source ListRequiredTags derives required-tag rows from (see
// services/resourcegroupstaggingapi/cross_service.go's TagPolicyProvider and
// compliance.go's requiredTagsFromPolicy). Central wiring, not the tagging
// service's own concern: it is the only place that knows about both backends.
func wireResourceGroupsTaggingPolicy(bk resourcegroupstaggingapibackend.StorageBackend, orgReg service.Registerable) {
	orgH, ok := orgReg.(*organizationsbackend.Handler)
	if !ok || orgH.Backend == nil {
		return
	}

	bk.RegisterTagPolicyProvider(func() (string, bool) {
		ep, err := orgH.Backend.DescribeEffectivePolicy("TAG_POLICY", "")
		if err != nil {
			return "", false
		}

		return ep.PolicyContent, true
	})
}

// wireResourceGroupsTaggingCore wires the original core set of tagging services
// (dynamodb, sqs, sns, lambda, kms, secretsmanager) plus the first sweep's
// compute/orchestration/CDN services, split out of wireResourceGroupsTagging to keep
// it under this repo's funlen limit.
func wireResourceGroupsTaggingCore(
	bk resourcegroupstaggingapibackend.StorageBackend,
	byName map[string]service.Registerable,
) {
	wireTaggingDDB(bk, byName["DynamoDB"])
	wireTaggingSQS(bk, byName["SQS"])
	wireTaggingSNS(bk, byName["SNS"])
	wireTaggingLambda(bk, byName["Lambda"])
	wireTaggingKMS(bk, byName["KMS"])
	wireTaggingSM(bk, byName["SecretsManager"])
	wireTaggingECS(bk, byName["ECS"])
	wireTaggingAthena(bk, byName["Athena"])
	wireTaggingGlue(bk, byName["Glue"])
	wireTaggingECR(bk, byName["ECR"])
	wireTaggingKinesis(bk, byName["Kinesis"])
	wireTaggingStepFunctions(bk, byName["StepFunctions"])
	wireTaggingCloudFront(bk, byName["CloudFront"])
	wireTaggingEKS(bk, byName["EKS"])
	wireTaggingBatch(bk, byName["Batch"])
	wireTaggingWAFv2(bk, byName["Wafv2"])
	wireTaggingBackup(bk, byName["Backup"])
	wireTaggingEFS(bk, byName["EFS"])
}

// wireResourceGroupsTaggingData wires the data-store services (DocDB, Neptune, RDS,
// ElastiCache), split out of wireResourceGroupsTagging to keep it under this repo's
// funlen limit.
func wireResourceGroupsTaggingData(
	bk resourcegroupstaggingapibackend.StorageBackend,
	byName map[string]service.Registerable,
) {
	// DocDB and Neptune must be wired ahead of RDS: both share the "rds" ARN service
	// for some or all of their resource kinds (see wireTaggingDocDB and
	// wireTaggingNeptune below), and resourcegroupstaggingapi tries ARN taggers in
	// registration order, stopping at the first handled=true match. RDS's own tagger
	// does not validate resource existence and would otherwise either shadow these
	// (if registered first) or get shadowed uselessly by them (if these ran
	// unconditionally after it).
	wireTaggingDocDB(bk, byName["DocDB"])
	wireTaggingNeptune(bk, byName["Neptune"])
	wireTaggingRDS(bk, byName["RDS"])
	wireTaggingElastiCache(bk, byName["ElastiCache"])
}

// wireResourceGroupsTaggingInfra wires the gopherstack-no6n re-audit sweep's services
// plus DAX/Detective/GuardDuty/Transfer/CognitoIDP/AppConfig/CodeCommit/
// ServiceDiscovery/MemoryDB, split out of wireResourceGroupsTagging to keep it under
// this repo's funlen limit.
func wireResourceGroupsTaggingInfra(
	bk resourcegroupstaggingapibackend.StorageBackend,
	byName map[string]service.Registerable,
) {
	// gopherstack-no6n: these eight were reported as untaggable by a grep for
	// "func.*TagResource(" that missed every non-standard method name (AddTags,
	// CreateTags, TagDeliveryStream, ...). Re-audited: seven have real native tagging
	// and are wired below; codebuild is not (see wireResourceGroupsTagging's package
	// doc, or PARITY.md, for why).
	wireTaggingRedshift(bk, byName["Redshift"])
	wireTaggingSageMaker(bk, byName["SageMaker"])
	wireTaggingFirehose(bk, byName["Firehose"])
	wireTaggingOpenSearch(bk, byName["OpenSearch"])
	wireTaggingCloudWatchLogs(bk, byName["CloudWatchLogs"])
	wireTaggingMQ(bk, byName["MQ"])
	wireTaggingEMR(bk, byName["EMR"])
	wireTaggingGrafana(bk, byName["Grafana"])
	wireTaggingOutposts(bk, byName["Outposts"])
	wireTaggingResilienceHub(bk, byName["ResilienceHub"])
	wireTaggingDirectConnect(bk, byName["DirectConnect"])
	wireTaggingMGN(bk, byName["MGN"])
	wireTaggingNetworkManager(bk, byName["NetworkManager"])
	wireTaggingLightsail(bk, byName["Lightsail"])
}

// wireResourceGroupsTaggingMisc wires DAX, Detective, GuardDuty, Transfer,
// CognitoIDP, AppConfig, CodeCommit, ServiceDiscovery, and MemoryDB, split out of
// wireResourceGroupsTagging to keep it under this repo's funlen limit.
func wireResourceGroupsTaggingMisc(
	bk resourcegroupstaggingapibackend.StorageBackend,
	byName map[string]service.Registerable,
) {
	wireTaggingDAX(bk, byName["DAX"])
	wireTaggingDetective(bk, byName["Detective"])
	wireTaggingGuardDuty(bk, byName["GuardDuty"])
	wireTaggingTransfer(bk, byName["Transfer"])
	wireTaggingCognitoIDP(bk, byName["CognitoIDP"])
	wireTaggingAppConfig(bk, byName["AppConfig"])
	wireTaggingCodeCommit(bk, byName["CodeCommit"])
	wireTaggingServiceDiscovery(bk, byName["ServiceDiscovery"])
	wireTaggingMemoryDB(bk, byName["MemoryDB"])
}

// wireResourceGroupsTaggingApps wires this sweep's services (gopherstack-3xne):
// AccessAnalyzer, DLM, Cost Explorer, MediaPackage, SWF, FIS, CodeConnections,
// MediaStore, MWAA, Pipes, Macie2, ManagedBlockchain, MediaConvert, DataSync,
// CodeDeploy, Inspector2.
func wireResourceGroupsTaggingApps(
	bk resourcegroupstaggingapibackend.StorageBackend,
	byName map[string]service.Registerable,
) {
	wireTaggingAccessAnalyzer(bk, byName["AccessAnalyzer"])
	wireTaggingDLM(bk, byName["DLM"])
	wireTaggingCE(bk, byName["Ce"])
	wireTaggingMediaPackage(bk, byName["MediaPackage"])
	wireTaggingSWF(bk, byName["SWF"])
	wireTaggingFIS(bk, byName["FIS"])
	wireTaggingCodeConnections(bk, byName["CodeConnections"])
	wireTaggingMediaStore(bk, byName["MediaStore"])
	wireTaggingMWAA(bk, byName["MWAA"])
	wireTaggingPipes(bk, byName["Pipes"])
	wireTaggingMacie2(bk, byName["Macie2"])
	wireTaggingManagedBlockchain(bk, byName["ManagedBlockchain"])
	wireTaggingMediaConvert(bk, byName["MediaConvert"])
	wireTaggingDataSync(bk, byName["DataSync"])
	wireTaggingCodeDeploy(bk, byName["CodeDeploy"])
	wireTaggingInspector2(bk, byName["Inspector2"])
}

// wireResourceGroupsTaggingExtra wires this sweep's services (gopherstack-3xne,
// fourth pass): RAM, Rekognition, Translate, AppStream, MediaTailor,
// VPCLattice, CodePipeline, KinesisAnalyticsV2, plus OpsWorks (gopherstack-91e0,
// once it was registered as a running service). Split out (rather than folded
// into wireResourceGroupsTaggingApps) to keep every group under this repo's
// funlen limit.
func wireResourceGroupsTaggingExtra(
	bk resourcegroupstaggingapibackend.StorageBackend,
	byName map[string]service.Registerable,
) {
	wireTaggingRAM(bk, byName["RAM"])
	wireTaggingRekognition(bk, byName["Rekognition"])
	wireTaggingTranslate(bk, byName["Translate"])
	wireTaggingAppStream(bk, byName["AppStream"])
	wireTaggingMediaTailor(bk, byName["MediaTailor"])
	wireTaggingVPCLattice(bk, byName["VPCLattice"])
	wireTaggingCodePipeline(bk, byName["CodePipeline"])
	wireTaggingKinesisAnalyticsV2(bk, byName["KinesisAnalyticsV2"])
	wireTaggingOpsWorks(bk, byName["OpsWorks"])
}

// wireResourceGroupsTaggingSweep5 wires this sweep's services (gopherstack-3xne,
// fifth pass): Comprehend, Shield, Transcribe, VerifiedPermissions, WAF Classic,
// SecurityHub, AppRunner, Route53Resolver, Timestream Write, S3 Tables, WorkMail,
// Pinpoint, Application Auto Scaling, CodeArtifact, Clean Rooms, App Mesh, Personalize,
// SESv2, X-Ray, AWS Config, and EventBridge Scheduler. Split out (rather than folded
// into an existing group) to keep every group under this repo's funlen limit.
func wireResourceGroupsTaggingSweep5(
	bk resourcegroupstaggingapibackend.StorageBackend,
	byName map[string]service.Registerable,
) {
	wireTaggingComprehend(bk, byName["Comprehend"])
	wireTaggingShield(bk, byName["Shield"])
	wireTaggingTranscribe(bk, byName["Transcribe"])
	wireTaggingVerifiedPermissions(bk, byName["VerifiedPermissions"])
	wireTaggingWAF(bk, byName["WAF"])
	wireTaggingSecurityHub(bk, byName["SecurityHub"])
	wireTaggingAppRunner(bk, byName["AppRunner"])
	wireTaggingRoute53Resolver(bk, byName["Route53Resolver"])
	wireTaggingTimestreamWrite(bk, byName["TimestreamWrite"])
	wireInventoryTimestreamQuery(bk, byName["TimestreamQuery"])
	wireTaggingS3Tables(bk, byName["S3tables"])
	wireTaggingS3(bk, byName["S3"])
	wireTaggingS3Control(bk, byName["S3Control"])
	wireTaggingWorkMail(bk, byName["WorkMail"])
	wireTaggingPinpoint(bk, byName["Pinpoint"])
	wireTaggingApplicationAutoScaling(bk, byName["ApplicationAutoscaling"])
	wireTaggingCodeArtifact(bk, byName["CodeArtifact"])
	wireTaggingCleanRooms(bk, byName["CleanRooms"])
	wireTaggingAppMesh(bk, byName["AppMesh"])
	wireTaggingPersonalize(bk, byName["Personalize"])
	wireTaggingSESv2(bk, byName["SESv2"])
	wireTaggingXRay(bk, byName["Xray"])
	wireTaggingAWSConfig(bk, byName["AWSConfig"])
	wireTaggingScheduler(bk, byName["Scheduler"])
}

// wireResourceGroupsTaggingSweep6 wires this sweep's services (gopherstack-pdqm):
// AppSync, EMR Serverless, ACM, SSO Admin, API Gateway, and Organizations. Split
// out (rather than folded into wireResourceGroupsTaggingSweep5) to keep every
// group under this repo's funlen limit.
func wireResourceGroupsTaggingSweep6(
	bk resourcegroupstaggingapibackend.StorageBackend,
	byName map[string]service.Registerable,
) {
	wireTaggingAppSync(bk, byName["AppSync"])
	wireTaggingEmrServerless(bk, byName["EmrServerless"])
	wireTaggingACM(bk, byName["ACM"])
	wireTaggingSSOAdmin(bk, byName["SsoAdmin"])
	wireTaggingAPIGatewayV2(bk, byName["APIGatewayV2"])
	wireTaggingAPIGateway(bk, byName["APIGateway"])
	wireTaggingOrganizations(bk, byName["Organizations"])
}

func wireTaggingDDB(
	bk resourcegroupstaggingapibackend.StorageBackend,
	ddbReg service.Registerable,
) {
	ddbH, ok := ddbReg.(*ddbbackend.DynamoDBHandler)
	if !ok {
		return
	}

	ddbBk, ok := ddbH.Backend.(*ddbbackend.InMemoryDB)
	if !ok {
		return
	}

	registerTaggingService(
		bk,
		func(_ context.Context) []resourcegroupstaggingapibackend.TaggedResource {
			tables := ddbBk.TaggedTables()
			out := make([]resourcegroupstaggingapibackend.TaggedResource, 0, len(tables))
			for _, t := range tables {
				out = append(out, resourcegroupstaggingapibackend.TaggedResource{
					ResourceARN:  t.ARN,
					ResourceType: "dynamodb:table",
					Tags:         t.Tags,
				})
			}

			return out
		},
		"dynamodb",
		func(ctx context.Context, arn string, newTags map[string]string) error {
			sdkTags := make([]ddbsdktypes.Tag, 0, len(newTags))
			for k, v := range newTags {
				tagKey, tagValue := k, v
				sdkTags = append(sdkTags, ddbsdktypes.Tag{Key: &tagKey, Value: &tagValue})
			}

			_, err := ddbBk.TagResource(ctx, &dynamodb.TagResourceInput{
				ResourceArn: aws.String(arn),
				Tags:        sdkTags,
			})

			return err
		},
		func(ctx context.Context, arn string, keys []string) error {
			_, err := ddbBk.UntagResource(ctx, &dynamodb.UntagResourceInput{
				ResourceArn: aws.String(arn),
				TagKeys:     keys,
			})

			return err
		},
	)
}

// taggedARNEntry holds an ARN and its tag map for cross-service tagging helpers.
type taggedARNEntry struct {
	Tags map[string]string
	ARN  string
}

// mapToTagSlice converts a tag map into a slice of a service's own Key/Value tag
// struct type via newTag, for services whose native TagResource takes []T rather than
// map[string]string. Shared by every wireTaggingXxx that needs this conversion so the
// conversion loop isn't duplicated per service (each service's tag struct is a
// distinct named type, so the loop itself can't be shared without this).
func mapToTagSlice[T any](tags map[string]string, newTag func(key, value string) T) []T {
	out := make([]T, 0, len(tags))
	for k, v := range tags {
		out = append(out, newTag(k, v))
	}

	return out
}

// wireTaggingARNResources registers a tagging service whose resources are described by
// a slice of taggedARNEntry values. arnService is passed to arnServiceIs (e.g. "sqs").
// resourceTypeOf computes the AWS resource-type string (e.g. "sqs:queue") for a given
// ARN; services whose flat ARN-keyed tag store holds exactly one resource kind can pass
// a closure that ignores its argument and returns a constant, while services that mix
// several kinds under one store (e.g. ECS clusters/services/task-definitions) can pass
// [resourceTypeFromARN] to derive the type per-ARN instead of hand-writing one wiring
// function per kind.
func wireTaggingARNResources(
	bk resourcegroupstaggingapibackend.StorageBackend,
	arnService string,
	resourceTypeOf func(arn string) string,
	listFn func() []taggedARNEntry,
	inventoryFn func(context.Context) []taggedARNEntry,
	tagFn func(string, map[string]string) error,
	untagFn func(string, []string) error,
) {
	if inventoryFn != nil {
		registerInventoryProvider(bk, func(ctx context.Context) []resourcegroupstaggingapibackend.TaggedResource {
			return entryResources(inventoryFn(ctx), resourceTypeOf)
		})
	}

	registerTaggingService(
		bk,
		func(_ context.Context) []resourcegroupstaggingapibackend.TaggedResource {
			return entryResources(listFn(), resourceTypeOf)
		},
		arnService,
		func(_ context.Context, arn string, newTags map[string]string) error {
			return tagFn(arn, newTags)
		},
		func(_ context.Context, arn string, keys []string) error {
			return untagFn(arn, keys)
		},
	)
}

// wireTaggingCtxARNResources is wireTaggingARNResources for services whose native
// TagResource/UntagResource take a context.Context as their first parameter (used
// elsewhere by those services for region or endpoint resolution) instead of the bare
// (arn, tags)/(arn, keys) shape wireTaggingARNResources expects. Kept as a separate
// helper (rather than a variant of wireTaggingARNResources) so ctx-less callers keep a
// ctx-less tagFn/untagFn signature.
func wireTaggingCtxARNResources(
	bk resourcegroupstaggingapibackend.StorageBackend,
	arnService string,
	resourceTypeOf func(arn string) string,
	listFn func() []taggedARNEntry,
	inventoryFn func(context.Context) []taggedARNEntry,
	tagFn func(context.Context, string, map[string]string) error,
	untagFn func(context.Context, string, []string) error,
) {
	if inventoryFn != nil {
		registerInventoryProvider(bk, func(ctx context.Context) []resourcegroupstaggingapibackend.TaggedResource {
			return entryResources(inventoryFn(ctx), resourceTypeOf)
		})
	}

	registerTaggingService(
		bk,
		func(_ context.Context) []resourcegroupstaggingapibackend.TaggedResource {
			return entryResources(listFn(), resourceTypeOf)
		},
		arnService,
		tagFn,
		untagFn,
	)
}

// constantResourceType returns a resourceTypeOf closure (see wireTaggingARNResources)
// that ignores the ARN and always returns t, for services whose flat ARN-keyed tag
// store holds exactly one AWS resource kind.
func constantResourceType(t string) func(string) string {
	return func(string) string { return t }
}

// arnResourceFieldCount is the number of colon-delimited fields in a well-formed AWS
// ARN: "arn:partition:service:region:account-id:resource".
const arnResourceFieldCount = 6

// resourceTypeFromARN derives an AWS resource-type string (e.g. "ecs:cluster") from
// arn's own resource segment, for services whose flat ARN-keyed tag store spans more
// than one resource kind. By AWS's own ARN convention the resource segment is either
// "type/id" (e.g. "cluster/my-cluster") or "type:id" (e.g. "function:my-fn"); this
// takes the portion before the first "/" or ":" and prefixes it with service. Falls
// back to service alone when the ARN is malformed or its resource segment has no
// type/id separator (matching the constant-type case for a single-kind resource,
// e.g. SQS/SNS whose resource segment is the bare resource name).
func resourceTypeFromARN(arn, service string) string {
	parts := strings.SplitN(arn, ":", arnResourceFieldCount)
	if len(parts) != arnResourceFieldCount {
		return service
	}

	resource := parts[arnResourceFieldCount-1]

	if idx := strings.IndexAny(resource, "/:"); idx >= 0 {
		return service + ":" + resource[:idx]
	}

	return service
}

// wafv2ResourceType derives the resource-type string for a WAFv2 ARN. Unlike the other
// services this file wires, WAFv2's resource segment nests the scope one level deeper
// than resourceTypeFromARN accounts for -- "{regional|global}/{kind}/{name}/{id}" (see
// InMemoryBackend.buildWebACLARN/ipSetARN/regexPatternSetARN/ruleGroupARN) -- so taking
// only the first "/"-delimited segment would yield "wafv2:regional" for every kind,
// silently colliding web ACLs, IP sets, regex pattern sets, and rule groups under one
// type and never matching AWS's real "wafv2:regional/webacl" style resource-type
// strings. This takes the first two segments instead.
func wafv2ResourceType(resourceARN string) string {
	parts := strings.SplitN(resourceARN, ":", arnResourceFieldCount)
	if len(parts) != arnResourceFieldCount {
		return "wafv2"
	}

	segs := strings.SplitN(parts[arnResourceFieldCount-1], "/", wafv2ResourceSegmentCount+1)
	if len(segs) < wafv2ResourceSegmentCount {
		return "wafv2"
	}

	return "wafv2:" + segs[0] + "/" + segs[1]
}

// wafv2ResourceSegmentCount is the number of "/"-delimited segments
// (scope, kind) wafv2ResourceType needs from a WAFv2 ARN's resource
// portion before the name/id segments it discards.
const wafv2ResourceSegmentCount = 2

// nestedResourceARNSegmentCount is the "/"-delimited segment count of a
// "parent/id/kind/id" nested ARN (see nestedResourceType).
const nestedResourceARNSegmentCount = 4

// nestedResourceType is resourceTypeFromARN for services whose flat ARN-keyed tag
// store mixes a top-level resource kind with a second kind nested one level beneath
// it ("parent/id/kind/id", e.g. GuardDuty's "detector/id/filter/id" or AppConfig's
// "application/id/environment/id"): a plain resourceTypeFromARN would take only the
// first segment and silently collide every nested kind under the parent's type,
// the same class of bug wafv2ResourceType exists to avoid. Returns the third segment
// for a 4-segment resource ("kind" in "parent/id/kind/id"), otherwise falls back to
// resourceTypeFromARN's first-segment rule (also correct for a bare, non-nested
// resource name with no "/" at all, e.g. CodePipeline's pipeline ARNs).
func nestedResourceType(resourceARN, service string) string {
	parts := strings.SplitN(resourceARN, ":", arnResourceFieldCount)
	if len(parts) != arnResourceFieldCount {
		return service
	}

	segs := strings.Split(parts[arnResourceFieldCount-1], "/")
	if len(segs) == nestedResourceARNSegmentCount {
		return service + ":" + segs[2]
	}

	return resourceTypeFromARN(resourceARN, service)
}

// s3tablesResourceType derives the resource-type string for an S3 Tables ARN.
// Buckets are flat ("bucket/{name}", 2 segments) but tables nest one level
// deeper under a namespace ("bucket/{bucket}/table/{namespace}/{table}", 5
// segments -- see InMemoryBackend.TableARN) -- neither resourceTypeFromARN
// (would read every table as a bucket) nor nestedResourceType (only handles
// exactly 4 segments) fits, so this checks for the literal "table" segment.
func s3tablesResourceType(resourceARN string) string {
	parts := strings.SplitN(resourceARN, ":", arnResourceFieldCount)
	if len(parts) != arnResourceFieldCount {
		return "s3tables"
	}

	segs := strings.Split(parts[arnResourceFieldCount-1], "/")
	if len(segs) >= s3tablesTableSegmentCount && segs[2] == "table" {
		return "s3tables:table"
	}

	return resourceTypeFromARN(resourceARN, "s3tables")
}

// s3tablesTableSegmentCount is the minimum "/"-delimited segment count of a
// table ARN ("bucket", "{bucket}", "table", ...) that s3tablesResourceType
// checks before reading the literal "table" segment.
const s3tablesTableSegmentCount = 3

// appmeshResourceType derives the resource-type string for an App Mesh ARN.
// Mesh sub-resources nest to varying depths -- a mesh itself is 2 segments
// ("mesh/{name}"), most sub-resources (virtualNode, virtualRouter,
// virtualGateway, virtualService) are 4 ("mesh/{name}/virtualNode/{name}"),
// and routes/gateway routes nest one level deeper still, at 6
// ("mesh/{name}/virtualRouter/{name}/route/{name}", see routeARN/
// gatewayRouteARN in virtual_routers.go/virtual_gateways.go) -- deeper than
// nestedResourceType's fixed 4-segment check handles. For any even segment
// count the innermost resource kind is always the second-to-last segment,
// so this generalizes that rule instead of hardcoding a depth.
func appmeshResourceType(resourceARN string) string {
	parts := strings.SplitN(resourceARN, ":", arnResourceFieldCount)
	if len(parts) != arnResourceFieldCount {
		return "appmesh"
	}

	segs := strings.Split(parts[arnResourceFieldCount-1], "/")
	if len(segs) >= appmeshMinNestedSegmentCount && len(segs)%appmeshSegmentPairSize == 0 {
		return "appmesh:" + segs[len(segs)-2]
	}

	return "appmesh"
}

// appmeshMinNestedSegmentCount and appmeshSegmentPairSize bound
// appmeshResourceType's "even segment count" check: a well-formed App Mesh
// resource segment is always a sequence of "kind/id" pairs.
const (
	appmeshMinNestedSegmentCount = 2
	appmeshSegmentPairSize       = 2
)
