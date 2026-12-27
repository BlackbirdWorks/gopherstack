package app

import (
	"context"
	"strings"

	"github.com/blackbirdworks/gopherstack/internal/wiring/common"
	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	svctags "github.com/blackbirdworks/gopherstack/pkgs/tags"
	accessanalyzerbackend "github.com/blackbirdworks/gopherstack/services/accessanalyzer"
	acmbackend "github.com/blackbirdworks/gopherstack/services/acm"
	apigwbackend "github.com/blackbirdworks/gopherstack/services/apigateway"
	appconfigbackend "github.com/blackbirdworks/gopherstack/services/appconfig"
	applicationautoscalingbackend "github.com/blackbirdworks/gopherstack/services/applicationautoscaling"
	appmeshbackend "github.com/blackbirdworks/gopherstack/services/appmesh"
	apprunnerbackend "github.com/blackbirdworks/gopherstack/services/apprunner"
	appstreambackend "github.com/blackbirdworks/gopherstack/services/appstream"
	appsyncbackend "github.com/blackbirdworks/gopherstack/services/appsync"
	awsconfigbackend "github.com/blackbirdworks/gopherstack/services/awsconfig"
	cebackend "github.com/blackbirdworks/gopherstack/services/ce"
	cleanroomsbackend "github.com/blackbirdworks/gopherstack/services/cleanrooms"
	codeartifactbackend "github.com/blackbirdworks/gopherstack/services/codeartifact"
	codecommitbackend "github.com/blackbirdworks/gopherstack/services/codecommit"
	codeconnectionsbackend "github.com/blackbirdworks/gopherstack/services/codeconnections"
	codedeploybackend "github.com/blackbirdworks/gopherstack/services/codedeploy"
	codepipelinebackend "github.com/blackbirdworks/gopherstack/services/codepipeline"
	cognitoidpbackend "github.com/blackbirdworks/gopherstack/services/cognitoidp"
	comprehendbackend "github.com/blackbirdworks/gopherstack/services/comprehend"
	datasyncbackend "github.com/blackbirdworks/gopherstack/services/datasync"
	daxbackend "github.com/blackbirdworks/gopherstack/services/dax"
	detectivebackend "github.com/blackbirdworks/gopherstack/services/detective"
	dlmbackend "github.com/blackbirdworks/gopherstack/services/dlm"
	emrserverlessbackend "github.com/blackbirdworks/gopherstack/services/emrserverless"
	fisbackend "github.com/blackbirdworks/gopherstack/services/fis"
	gluebackend "github.com/blackbirdworks/gopherstack/services/glue"
	guarddutybackend "github.com/blackbirdworks/gopherstack/services/guardduty"
	inspector2backend "github.com/blackbirdworks/gopherstack/services/inspector2"
	kinesisanalyticsv2backend "github.com/blackbirdworks/gopherstack/services/kinesisanalyticsv2"
	macie2backend "github.com/blackbirdworks/gopherstack/services/macie2"
	managedblockchainbackend "github.com/blackbirdworks/gopherstack/services/managedblockchain"
	mediaconvertbackend "github.com/blackbirdworks/gopherstack/services/mediaconvert"
	mediapackagebackend "github.com/blackbirdworks/gopherstack/services/mediapackage"
	mediastorebackend "github.com/blackbirdworks/gopherstack/services/mediastore"
	mediatailorbackend "github.com/blackbirdworks/gopherstack/services/mediatailor"
	memorydbbackend "github.com/blackbirdworks/gopherstack/services/memorydb"
	mwaabackend "github.com/blackbirdworks/gopherstack/services/mwaa"
	opsworksbackend "github.com/blackbirdworks/gopherstack/services/opsworks"
	organizationsbackend "github.com/blackbirdworks/gopherstack/services/organizations"
	personalizebackend "github.com/blackbirdworks/gopherstack/services/personalize"
	pinpointbackend "github.com/blackbirdworks/gopherstack/services/pinpoint"
	pipesbackend "github.com/blackbirdworks/gopherstack/services/pipes"
	rambackend "github.com/blackbirdworks/gopherstack/services/ram"
	rekognitionbackend "github.com/blackbirdworks/gopherstack/services/rekognition"
	resourcegroupstaggingapibackend "github.com/blackbirdworks/gopherstack/services/resourcegroupstaggingapi"
	route53resolverbackend "github.com/blackbirdworks/gopherstack/services/route53resolver"
	s3backend "github.com/blackbirdworks/gopherstack/services/s3"
	s3controlbackend "github.com/blackbirdworks/gopherstack/services/s3control"
	s3tablesbackend "github.com/blackbirdworks/gopherstack/services/s3tables"
	schedulerbackend "github.com/blackbirdworks/gopherstack/services/scheduler"
	securityhubbackend "github.com/blackbirdworks/gopherstack/services/securityhub"
	servicediscoverybackend "github.com/blackbirdworks/gopherstack/services/servicediscovery"
	sesv2backend "github.com/blackbirdworks/gopherstack/services/sesv2"
	shieldbackend "github.com/blackbirdworks/gopherstack/services/shield"
	ssoadminbackend "github.com/blackbirdworks/gopherstack/services/ssoadmin"
	swfbackend "github.com/blackbirdworks/gopherstack/services/swf"
	timestreamwritebackend "github.com/blackbirdworks/gopherstack/services/timestreamwrite"
	transcribebackend "github.com/blackbirdworks/gopherstack/services/transcribe"
	transferbackend "github.com/blackbirdworks/gopherstack/services/transfer"
	translatebackend "github.com/blackbirdworks/gopherstack/services/translate"
	verifiedpermissionsbackend "github.com/blackbirdworks/gopherstack/services/verifiedpermissions"
	vpclatticebackend "github.com/blackbirdworks/gopherstack/services/vpclattice"
	wafbackend "github.com/blackbirdworks/gopherstack/services/waf"
	workmailbackend "github.com/blackbirdworks/gopherstack/services/workmail"
	xraybackend "github.com/blackbirdworks/gopherstack/services/xray"
)

// wireTaggingDAX wires the DAX backend into the Resource Groups Tagging API. DAX only
// assigns ARNs to clusters -- ParameterGroup and SubnetGroup have no Arn field in the
// real SDK types (see InMemoryBackend.arnExists) -- a single resource kind whose ARN
// segment is "cache/{name}" (not "cluster/{name}"), so common.ResourceTypeFromARN derives
// "dax:cache". TagResource/UntagResource return the resulting tag set alongside an
// error, unlike the bare-error shape wireTaggingARNResources expects, so their results
// are adapted away here.
func wireTaggingDAX(bk resourcegroupstaggingapibackend.StorageBackend, daxReg service.Registerable) {
	h, ok := daxReg.(*daxbackend.Handler)
	if !ok {
		return
	}

	wireRegionalTagging(bk, regionalTagSpec[*daxbackend.InMemoryBackend]{
		arnService:     "dax",
		resourceTypeOf: arnResourceType("dax"),
		backendFor: regionalBackendFor[*daxbackend.InMemoryBackend](
			func(region string) any { return h.BackendFor(region) }),
		list: func(b *daxbackend.InMemoryBackend) []common.TaggedARNEntry { return taggedEntries(b.TaggedResources()) },
		inventory: func(b *daxbackend.InMemoryBackend) []common.TaggedARNEntry {
			return taggedEntries(b.InventoryResources())
		},
		tag: func(b *daxbackend.InMemoryBackend, _ context.Context, arn string, tags map[string]string) error {
			_, err := b.TagResource(arn, tags)

			return err
		},
		untag: func(b *daxbackend.InMemoryBackend, _ context.Context, arn string, keys []string) error {
			_, err := b.UntagResource(arn, keys)

			return err
		},
	})
}

// wireTaggingDetective wires the Detective backend into the Resource Groups Tagging
// API. Detective only tags behavior graphs, whose ARN resource segment is
// "graph:{id}" (colon-delimited, not "graph/{id}") -- common.ResourceTypeFromARN handles
// both separators, deriving "detective:graph".
func wireTaggingDetective(bk resourcegroupstaggingapibackend.StorageBackend, detReg service.Registerable) {
	if h, ok := detReg.(*detectivebackend.Handler); ok {
		wireStdRegionalTagging[*detectivebackend.InMemoryBackend, detectivebackend.TaggedEntry](
			bk, "detective", arnResourceType("detective"),
			func(region string) any { return h.BackendFor(region) })
	}
}

// wireTaggingGuardDuty wires the GuardDuty backend into the Resource Groups Tagging
// API. GuardDuty tags detectors and malware protection plans directly ("detector/{id}",
// "malware-protection-plan/{id}") but also filters, IP sets, threat intel/entity sets,
// trusted entity sets, and publishing destinations nested one level under their owning
// detector ("detector/{id}/{kind}/{id}", see InMemoryBackend.syncResourceTagsFromARN)
// -- a plain common.ResourceTypeFromARN would take only the first segment and collide every
// nested kind under "guardduty:detector", so nestedResourceType is used instead.
func wireTaggingGuardDuty(bk resourcegroupstaggingapibackend.StorageBackend, gdReg service.Registerable) {
	if h, ok := gdReg.(*guarddutybackend.Handler); ok {
		wireStdRegionalTagging[*guarddutybackend.InMemoryBackend, guarddutybackend.TaggedEntry](
			bk, "guardduty", func(arn string) string { return nestedResourceType(arn, "guardduty") },
			func(region string) any { return h.BackendFor(region) })
	}
}

// wireTaggingTransfer wires the Transfer Family backend into the Resource Groups
// Tagging API. Most Transfer resource kinds (server, user, connector, certificate,
// profile, webapp, workflow, host-key) put their own kind as the ARN's first segment,
// but agreements nest under their owning server ("server/{id}/agreement/{id}") --
// nestedResourceType handles both shapes, deriving "transfer:agreement" for the
// nested case instead of colliding it under "transfer:server".
func wireTaggingTransfer(bk resourcegroupstaggingapibackend.StorageBackend, xferReg service.Registerable) {
	if h, ok := xferReg.(*transferbackend.Handler); ok {
		wireStdRegionalTagging[*transferbackend.InMemoryBackend, transferbackend.TaggedEntry](
			bk, "transfer", func(arn string) string { return nestedResourceType(arn, "transfer") },
			func(region string) any { return h.BackendFor(region) })
	}
}

// wireTaggingCognitoIDP wires the Cognito Identity Provider backend into the Resource
// Groups Tagging API. Only user pools are tagged, ARN segment "userpool/{id}", so
// common.ResourceTypeFromARN derives "cognito-idp:userpool" (the real ARN service namespace
// is "cognito-idp", not "cognitoidp"). TagResource/UntagResource have no error return,
// unlike the error-returning shape wireTaggingARNResources expects, so they are
// adapted away here.
func wireTaggingCognitoIDP(bk resourcegroupstaggingapibackend.StorageBackend, idpReg service.Registerable) {
	h, ok := idpReg.(*cognitoidpbackend.Handler)
	if !ok {
		return
	}

	wireRegionalTagging(bk, regionalTagSpec[*cognitoidpbackend.InMemoryBackend]{
		arnService:     "cognito-idp",
		resourceTypeOf: arnResourceType("cognito-idp"),
		backendFor: regionalBackendFor[*cognitoidpbackend.InMemoryBackend](
			func(r string) any { return h.RegionHandler(r).Backend }),
		list: func(b *cognitoidpbackend.InMemoryBackend) []common.TaggedARNEntry {
			return taggedEntries(b.TaggedResources())
		},
		inventory: func(b *cognitoidpbackend.InMemoryBackend) []common.TaggedARNEntry {
			return taggedEntries(b.InventoryResources())
		},
		tag: func(b *cognitoidpbackend.InMemoryBackend, _ context.Context, arn string, t map[string]string) error {
			b.TagResource(arn, t)

			return nil
		},
		untag: func(b *cognitoidpbackend.InMemoryBackend, _ context.Context, arn string, k []string) error {
			b.UntagResource(arn, k)

			return nil
		},
	})
}

// wireTaggingAppConfig wires the AppConfig backend into the Resource Groups Tagging
// API. Applications, deployment strategies, extensions, and extension associations put
// their own kind as the ARN's first segment, but environments, configuration profiles,
// and experiment definitions nest under their owning application
// ("application/{id}/{kind}/{id}") -- nestedResourceType handles both shapes.
func wireTaggingAppConfig(bk resourcegroupstaggingapibackend.StorageBackend, acReg service.Registerable) {
	if h, ok := acReg.(*appconfigbackend.Handler); ok {
		wireStdRegionalTagging[*appconfigbackend.InMemoryBackend, appconfigbackend.TaggedEntry](
			bk, "appconfig", func(arn string) string { return nestedResourceType(arn, "appconfig") },
			func(region string) any { return h.BackendFor(region) })
	}
}

// wireTaggingCodeCommit wires the CodeCommit backend into the Resource Groups Tagging
// API. Only repositories are tagged, and their ARNs carry no type segment at all
// (arn:aws:codecommit:{region}:{account}:{repo-name}, matching real AWS's
// documented ARN format), so this uses a constant resource type -- the same shape
// SQS/SNS use for their own bare-name ARNs -- rather than common.ResourceTypeFromARN, which
// would fall back to just "codecommit" with no ":repository" suffix.
func wireTaggingCodeCommit(bk resourcegroupstaggingapibackend.StorageBackend, ccReg service.Registerable) {
	if h, ok := ccReg.(*codecommitbackend.Handler); ok {
		wireStdRegionalTagging[*codecommitbackend.InMemoryBackend, codecommitbackend.TaggedEntry](
			bk, "codecommit", constantResourceType("codecommit:repository"),
			func(region string) any { return h.RegionHandler(region).Backend })
	}
}

// wireTaggingServiceDiscovery wires the Cloud Map (servicediscovery) backend into the
// Resource Groups Tagging API. Namespaces and services each keep their own kind as
// the ARN's first segment ("namespace/{id}", "service/{id}"), so common.ResourceTypeFromARN
// derives the per-resource type.
func wireTaggingServiceDiscovery(bk resourcegroupstaggingapibackend.StorageBackend, sdReg service.Registerable) {
	if h, ok := sdReg.(*servicediscoverybackend.Handler); ok {
		wireStdRegionalTagging[*servicediscoverybackend.InMemoryBackend, servicediscoverybackend.TaggedEntry](
			bk, "servicediscovery", arnResourceType("servicediscovery"),
			func(region string) any { return h.RegionHandler(region).Backend })
	}
}

// wireTaggingMemoryDB wires the MemoryDB backend into the Resource Groups Tagging API.
// Clusters, ACLs, subnet groups, users, parameter groups, and snapshots each keep
// their own kind as the ARN's first segment ("cluster/{name}", "acl/{name}", ...)
// across per-region stores, so common.ResourceTypeFromARN derives the per-resource type.
// TagResource/UntagResource take a context, so this uses wireTaggingCtxARNResources
// rather than the ctx-dropping wireTaggingARNResources helper.
func wireTaggingMemoryDB(bk resourcegroupstaggingapibackend.StorageBackend, mdbReg service.Registerable) {
	mdbH, ok := mdbReg.(*memorydbbackend.Handler)
	if !ok {
		return
	}

	mdbBk, ok := mdbH.Backend.(*memorydbbackend.InMemoryBackend)
	if !ok {
		return
	}

	wireTaggingCtxARNResources(
		bk, "memorydb",
		func(arn string) string { return common.ResourceTypeFromARN(arn, "memorydb") },
		func() []common.TaggedARNEntry { return taggedEntries(mdbBk.TaggedResources()) },
		func(_ context.Context) []common.TaggedARNEntry { return taggedEntries(mdbBk.InventoryResources()) },
		mdbBk.TagResource,
		mdbBk.UntagResource,
	)
}

// wireTaggingAccessAnalyzer wires the IAM Access Analyzer backend into the Resource
// Groups Tagging API. Access Analyzer tags only analyzers ("analyzer/{name}", see
// InMemoryBackend.analyzerARN), a single resource kind, so this uses a constant
// resource type rather than common.ResourceTypeFromARN.
func wireTaggingAccessAnalyzer(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	if h, ok := reg.(*accessanalyzerbackend.Handler); ok {
		wireStdRegionalTagging[*accessanalyzerbackend.InMemoryBackend, accessanalyzerbackend.TaggedEntry](
			bk, "access-analyzer", constantResourceType("access-analyzer:analyzer"),
			func(region string) any { return h.BackendFor(region) })
	}
}

// wireTaggingDLM wires the DLM backend into the Resource Groups Tagging API. DLM tags
// only lifecycle policies ("policy/{id}", see InMemoryBackend's policyARN callers), a
// single resource kind, so this uses a constant resource type.
func wireTaggingDLM(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	if h, ok := reg.(*dlmbackend.Handler); ok {
		wireStdRegionalTagging[*dlmbackend.InMemoryBackend, dlmbackend.TaggedEntry](
			bk, "dlm", constantResourceType("dlm:policy"),
			func(region string) any { return h.BackendFor(region) })
	}
}

// wireTaggingOpsWorks wires the OpsWorks backend into the Resource Groups Tagging API.
// OpsWorks only accepts stack or layer ARNs (see services/opsworks/tags.go's
// resourceExists), so common.ResourceTypeFromARN correctly derives "opsworks:stack" or
// "opsworks:layer" from each tagged ARN's resource segment.
func wireTaggingOpsWorks(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	if h, ok := reg.(*opsworksbackend.Handler); ok {
		wireStdRegionalTagging[*opsworksbackend.InMemoryBackend, opsworksbackend.TaggedEntry](
			bk, "opsworks", arnResourceType("opsworks"),
			func(region string) any { return h.BackendFor(region) })
	}
}

// wireTaggingComprehend wires the Comprehend backend into the Resource Groups Tagging
// API. Comprehend keeps tags for every job/resource kind it supports in one flat
// ARN-keyed lookup, so common.ResourceTypeFromARN derives the per-resource type. Confirmed
// against services/comprehend/store.go's resourceARN helper: "comprehend", region,
// account, resourceType+"/"+name(+"/version/"+version for versioned resources, which
// still derives the correct base type since common.ResourceTypeFromARN only reads up to the
// first "/").
func wireTaggingComprehend(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*comprehendbackend.Handler)
	if !ok {
		return
	}

	wireRegionalTagging(bk, regionalTagSpec[*comprehendbackend.InMemoryBackend]{
		arnService:     "comprehend",
		resourceTypeOf: arnResourceType("comprehend"),
		backendFor:     h.BackendFor,
		list: func(b *comprehendbackend.InMemoryBackend) []common.TaggedARNEntry {
			return taggedEntries(b.TaggedResources())
		},
		inventory: func(b *comprehendbackend.InMemoryBackend) []common.TaggedARNEntry {
			return taggedEntries(b.InventoryResources())
		},
		tag: func(b *comprehendbackend.InMemoryBackend, _ context.Context, arn string, tags map[string]string) error {
			return b.TagResource(arn, common.MapToTagSlice(tags, func(k, v string) comprehendbackend.Tag {
				return comprehendbackend.Tag{Key: k, Value: v}
			}))
		},
		untag: func(b *comprehendbackend.InMemoryBackend, _ context.Context, arn string, keys []string) error {
			return b.UntagResource(arn, keys)
		},
	})
}

// wireTaggingShield wires the Shield backend into the Resource Groups Tagging API.
// TagResource/ListTagsForResource/UntagResource only resolve Shield protection ARNs or
// resource ARNs already associated with a protection (see resolveTaggableProtection in
// services/shield/tags.go) -- protection groups build their own ARN
// (protectionGroupARN) but are never accepted by TagResource, so protections are the
// only taggable kind and a constant resource type is used, matching this repo's
// SQS/SNS-style single-kind convention.
func wireTaggingShield(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*shieldbackend.Handler)
	if !ok {
		return
	}

	sBk, ok := h.Backend.(*shieldbackend.InMemoryBackend)
	if !ok {
		return
	}

	wireTaggingARNResources(
		bk, "shield", constantResourceType("shield:protection"),
		func() []common.TaggedARNEntry { return taggedEntries(sBk.TaggedResources()) },
		func(_ context.Context) []common.TaggedARNEntry { return taggedEntries(sBk.InventoryResources()) },
		sBk.TagResource,
		sBk.UntagResource,
	)
}

// wireTaggingTranscribe wires the Transcribe backend into the Resource Groups Tagging
// API. Transcribe keeps tags for every job/vocabulary/model kind it supports in one flat
// ARN-keyed lookup, so common.ResourceTypeFromARN derives the per-resource type. Confirmed
// against services/transcribe/store.go's resourceARN helper: "transcribe",
// config.DefaultRegion, defaultAccountID, resourceType+"/"+name.
func wireTaggingTranscribe(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	if h, ok := reg.(*transcribebackend.Handler); ok {
		wireStdRegionalTagging[*transcribebackend.InMemoryBackend, transcribebackend.TaggedEntry](
			bk, "transcribe", arnResourceType("transcribe"),
			func(region string) any { return h.BackendFor(region) })
	}
}

// wireTaggingVerifiedPermissions wires the Verified Permissions backend into the
// Resource Groups Tagging API. It keeps tags for policy stores, policies, policy
// templates, and identity sources in one flat ARN-keyed lookup, so common.ResourceTypeFromARN
// derives the per-resource type. Confirmed against services/verifiedpermissions'
// arn.Build call sites: "verifiedpermissions", region (sometimes ""), account,
// resourceType+"/"+resourceID.
func wireTaggingVerifiedPermissions(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	if h, ok := reg.(*verifiedpermissionsbackend.Handler); ok {
		wireStdRegionalTagging[*verifiedpermissionsbackend.InMemoryBackend, verifiedpermissionsbackend.TaggedEntry](
			bk, "verifiedpermissions", arnResourceType("verifiedpermissions"),
			func(region string) any { return h.BackendFor(region) })
	}
}

// wireTaggingWAF wires the WAF Classic backend into the Resource Groups Tagging API.
// WAF keeps tags for IP sets, rules, rule groups, rate-based rules, and web ACLs in one
// flat ARN-keyed lookup, so common.ResourceTypeFromARN derives the per-resource type. Confirmed
// against services/waf's arn.Build call sites: "waf", "" (global, no region), account,
// kind+"/"+id.
func wireTaggingWAF(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*wafbackend.Handler)
	if !ok {
		return
	}

	wBk, ok := h.Backend.(*wafbackend.InMemoryBackend)
	if !ok {
		return
	}

	wireTaggingARNResources(
		bk, "waf",
		func(arn string) string { return common.ResourceTypeFromARN(arn, "waf") },
		func() []common.TaggedARNEntry { return taggedEntries(wBk.TaggedResources()) },
		func(_ context.Context) []common.TaggedARNEntry { return taggedEntries(wBk.InventoryResources()) },
		wBk.TagResource,
		wBk.UntagResource,
	)
}

// wireTaggingSecurityHub wires the Security Hub backend into the Resource Groups
// Tagging API. It keeps tags for every resource kind it supports (hubs, standards
// subscriptions, configuration policies, aggregators, connectors, action targets,
// finding aggregators, and more) in one flat ARN-keyed lookup, so common.ResourceTypeFromARN
// derives the per-resource type. Confirmed against services/securityhub's arn.Build
// call sites: "securityhub", region, account, kind+"/"+id (fmt.Sprintf-built, same
// "type/id" shape).
func wireTaggingSecurityHub(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	if h, ok := reg.(*securityhubbackend.Handler); ok {
		wireStdRegionalTagging[*securityhubbackend.InMemoryBackend, securityhubbackend.TaggedEntry](
			bk, "securityhub", arnResourceType("securityhub"),
			func(region string) any { return h.BackendFor(region) })
	}
}

// wireTaggingAppRunner wires the App Runner backend into the Resource Groups Tagging
// API. It keeps tags for services, auto-scaling configurations, connections,
// observability configurations, VPC connectors, and VPC ingress connections in one flat
// ARN-keyed lookup; resourceExists (services/apprunner/tags.go) accepts all six kinds,
// so common.ResourceTypeFromARN derives the per-resource type from each ARN's own leading
// segment (e.g. "autoscalingconfiguration/{name}/{revision}/{id}" still yields
// "apprunner:autoscalingconfiguration" -- common.ResourceTypeFromARN reads only up to the
// first "/", so the extra revision/id segments of this single-kind compound key don't
// need nestedResourceType).
func wireTaggingAppRunner(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	if h, ok := reg.(*apprunnerbackend.Handler); ok {
		wireStdRegionalTagging[*apprunnerbackend.InMemoryBackend, apprunnerbackend.TaggedEntry](
			bk, "apprunner", arnResourceType("apprunner"),
			func(region string) any { return h.BackendFor(region) })
	}
}

// wireTaggingRoute53Resolver wires the Route 53 Resolver backend into the Resource
// Groups Tagging API. It keeps tags for every resource kind it supports (resolver
// endpoints, resolver rules, resolver configs, firewall domain lists, firewall rules,
// firewall rule groups, firewall rule group associations, outpost resolvers, and query
// log configs) in one flat ARN-keyed lookup with no nesting -- every kind is its own
// top-level "type/id" segment (confirmed against every arn.Build call site in the
// package) -- so common.ResourceTypeFromARN derives the per-resource type.
// TagResource/UntagResource take a context (used for region resolution), so this uses
// wireTaggingCtxARNResources.
func wireTaggingRoute53Resolver(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*route53resolverbackend.Handler)
	if !ok {
		return
	}

	r53Bk, ok := h.Backend.(*route53resolverbackend.InMemoryBackend)
	if !ok {
		return
	}

	wireTaggingCtxARNResources(
		bk, "route53resolver",
		func(arn string) string { return common.ResourceTypeFromARN(arn, "route53resolver") },
		func() []common.TaggedARNEntry { return taggedEntries(r53Bk.TaggedResources()) },
		func(_ context.Context) []common.TaggedARNEntry { return taggedEntries(r53Bk.InventoryResources()) },
		func(ctx context.Context, arn string, tags map[string]string) error {
			return r53Bk.TagResource(ctx, arn, svctags.MapToKV(tags))
		},
		r53Bk.UntagResource,
	)
}

// wireTaggingTimestreamWrite wires the Timestream Write backend into the Resource
// Groups Tagging API. Its ARN service namespace is "timestream", not "timestreamwrite"
// (confirmed against services/timestreamwrite/store.go's databaseARN/tableARN
// helpers). Tables nest one level under their database
// ("database/{db}/table/{table}"), which nestedResourceType handles (a bare database
// ARN falls back to common.ResourceTypeFromARN's first-segment rule).
func wireTaggingTimestreamWrite(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	if h, ok := reg.(*timestreamwritebackend.Handler); ok {
		wireStdRegionalTagging[*timestreamwritebackend.InMemoryBackend, timestreamwritebackend.TaggedEntry](
			bk, "timestream", func(arn string) string { return nestedResourceType(arn, "timestream") },
			func(region string) any { return h.BackendFor(region) })
	}
}

// wireTaggingS3Tables wires the S3 Tables backend into the Resource Groups Tagging
// API. It tags both table bucket ARNs and table ARNs, which nest a table under a
// namespace under a bucket (see s3tablesResourceType's doc comment for why neither
// common.ResourceTypeFromARN nor nestedResourceType fits this depth).
func wireTaggingS3Tables(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	if h, ok := reg.(*s3tablesbackend.Handler); ok {
		wireStdRegionalTagging[*s3tablesbackend.InMemoryBackend, s3tablesbackend.TaggedEntry](
			bk, "s3tables", s3tablesResourceType,
			func(region string) any { return h.BackendFor(region) })
	}
}

// wireTaggingS3 wires S3 into the Tagging API; s3OwnsARN keeps S3 Control ARNs, which share
// the "s3" service token, from being claimed by S3 (gopherstack-8kco).
func wireTaggingS3(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*s3backend.S3Handler)
	if !ok {
		return
	}

	s3Bk, ok := h.Backend.(*s3backend.InMemoryBackend)
	if !ok {
		return
	}

	bk.RegisterProvider(func(_ context.Context) []resourcegroupstaggingapibackend.TaggedResource {
		items := s3Bk.TaggedResources()
		out := make([]resourcegroupstaggingapibackend.TaggedResource, 0, len(items))

		for _, item := range items {
			out = append(out, resourcegroupstaggingapibackend.TaggedResource{
				ResourceARN:  item.ARN,
				ResourceType: "s3:bucket",
				Tags:         item.Tags,
			})
		}

		return out
	})

	bk.RegisterARNTagger(func(_ context.Context, arnStr string, newTags map[string]string) (bool, error) {
		if !s3OwnsARN(arnStr) {
			return false, nil
		}

		return true, s3Bk.MergeBucketTags(s3BucketNameFromARN(arnStr), newTags)
	})

	bk.RegisterARNUntagger(func(_ context.Context, arnStr string, keys []string) (bool, error) {
		if !s3OwnsARN(arnStr) {
			return false, nil
		}

		return true, s3Bk.RemoveBucketTags(s3BucketNameFromARN(arnStr), keys)
	})
}

// s3OwnsARN reports whether arnStr is a plain S3 bucket ARN (arn:aws:s3:::name)
// rather than one of S3 Control's own resources under the shared "s3" ARN
// service token. S3 bucket names can never contain "/" (bucket naming rules),
// while every S3 Control resource kind nests a "kind/id" segment (accesspoint/,
// job/, access-grants/, ... -- see services/s3control/store.go's arnFmt*
// constants), so an unslashed resource segment is unambiguously a bucket.
func s3OwnsARN(arnStr string) bool {
	if !common.ARNServiceIs(arnStr, "s3") {
		return false
	}

	parts := strings.SplitN(arnStr, ":", common.ARNFieldCount)

	return len(parts) == common.ARNFieldCount && !strings.Contains(parts[common.ARNFieldCount-1], "/")
}

// s3BucketNameFromARN extracts the bucket name from a bucket ARN
// (arn:aws:s3:::name). Callers must confirm s3OwnsARN first.
func s3BucketNameFromARN(arnStr string) string {
	parts := strings.SplitN(arnStr, ":", common.ARNFieldCount)
	if len(parts) != common.ARNFieldCount {
		return ""
	}

	return parts[common.ARNFieldCount-1]
}

// wireTaggingS3Control wires the S3 Control backend into the Resource Groups
// Tagging API, covering only the resource kinds taggable through its generic
// TagResource/UntagResource/ListTagsForResource ops (access points, Object
// Lambda access points, multi-region access points, access grants -- see
// InMemoryBackend.TaggedResources' doc comment). Batch job tags and Storage
// Lens configuration tags are real, separate AWS ops
// (Put/Get/DeleteJobTagging, Put/GetStorageLensConfigurationTagging) with no
// generic ARN-tagger equivalent, and Outposts bucket tags live in their own
// name-keyed store (bucketTagging, not ARN-keyed) -- none of the three fit
// this dispatch shape and remain unwired.
func wireTaggingS3Control(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*s3controlbackend.Handler)
	if !ok {
		return
	}

	s3cBk := h.Backend
	if s3cBk == nil {
		return
	}

	registerInventoryFn(bk, s3cBk.InventoryResources, s3controlResourceType)

	bk.RegisterProvider(func(_ context.Context) []resourcegroupstaggingapibackend.TaggedResource {
		items := s3cBk.TaggedResources()
		out := make([]resourcegroupstaggingapibackend.TaggedResource, 0, len(items))

		for _, item := range items {
			out = append(out, resourcegroupstaggingapibackend.TaggedResource{
				ResourceARN:  item.ARN,
				ResourceType: s3controlResourceType(item.ARN),
				Tags:         item.Tags,
			})
		}

		return out
	})

	bk.RegisterARNTagger(func(_ context.Context, arnStr string, newTags map[string]string) (bool, error) {
		if !s3controlOwnsARN(arnStr) {
			return false, nil
		}

		s3cBk.TagResource(arnStr, newTags)

		return true, nil
	})

	bk.RegisterARNUntagger(func(_ context.Context, arnStr string, keys []string) (bool, error) {
		if !s3controlOwnsARN(arnStr) {
			return false, nil
		}

		s3cBk.UntagResource(arnStr, keys)

		return true, nil
	})
}

// s3controlOwnsARN reports whether arnStr is one of S3 Control's generically
// taggable resources (see wireTaggingS3Control): Object Lambda access points
// use the "s3-object-lambda" ARN service token outright, while access points
// and access grants share the "s3" token with S3 bucket ARNs -- see
// s3OwnsARN's doc comment for why requiring a nested "kind/id" resource
// segment distinguishes them.
func s3controlOwnsARN(arnStr string) bool {
	if common.ARNServiceIs(arnStr, "s3-object-lambda") {
		return true
	}

	if !common.ARNServiceIs(arnStr, "s3") {
		return false
	}

	parts := strings.SplitN(arnStr, ":", common.ARNFieldCount)

	return len(parts) == common.ARNFieldCount && strings.Contains(parts[common.ARNFieldCount-1], "/")
}

// s3controlResourceType derives the AWS resource-type string for an s3control
// ARN (e.g. "s3:accesspoint", "s3-object-lambda:accesspoint") from the ARN's
// own service field, since s3controlOwnsARN accepts ARNs from two different
// ARN service tokens.
func s3controlResourceType(resourceARN string) string {
	parts := strings.SplitN(resourceARN, ":", common.ARNFieldCount)
	if len(parts) != common.ARNFieldCount {
		return "s3control"
	}

	return common.ResourceTypeFromARN(resourceARN, parts[2])
}

// wireTaggingAppSync wires the AppSync backend into the Resource Groups Tagging API.
// AppSync's own generic TagResource/UntagResource take an apiId, not the resourceArn
// the tagging aggregator deals in (see appsync.InMemoryBackend.TagResource's doc
// comment), so appsyncAPIIDFromARN bridges the two.
func wireTaggingAppSync(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*appsyncbackend.Handler)
	if !ok {
		return
	}

	wireRegionalTagging(bk, regionalTagSpec[*appsyncbackend.InMemoryBackend]{
		arnService:     "appsync",
		resourceTypeOf: arnResourceType("appsync"),
		backendFor: regionalBackendFor[*appsyncbackend.InMemoryBackend](
			func(region string) any { return h.BackendFor(region) }),
		list: func(b *appsyncbackend.InMemoryBackend) []common.TaggedARNEntry {
			return taggedEntries(b.TaggedResources())
		},
		inventory: func(b *appsyncbackend.InMemoryBackend) []common.TaggedARNEntry {
			return taggedEntries(b.InventoryResources())
		},
		tag: func(b *appsyncbackend.InMemoryBackend, _ context.Context, arnStr string, tags map[string]string) error {
			return b.TagResource(appsyncAPIIDFromARN(arnStr), tags)
		},
		untag: func(b *appsyncbackend.InMemoryBackend, _ context.Context, arnStr string, keys []string) error {
			return b.UntagResource(appsyncAPIIDFromARN(arnStr), keys)
		},
	})
}

// appsyncAPIIDFromARN extracts the apiId from an AppSync resource ARN
// (arn:aws:appsync:region:account:apis/{apiId}). Both GraphqlAPI (v1) and
// Api (v2 Event API) resources share this ARN shape (see
// appsync.InMemoryBackend.TagResource's doc comment).
func appsyncAPIIDFromARN(arnStr string) string {
	parts := strings.SplitN(arnStr, ":", common.ARNFieldCount)
	if len(parts) != common.ARNFieldCount {
		return ""
	}

	const apisPrefix = "apis/"

	resource := parts[common.ARNFieldCount-1]
	if !strings.HasPrefix(resource, apisPrefix) {
		return ""
	}

	return resource[len(apisPrefix):]
}

// wireTaggingEmrServerless wires the EMR Serverless backend into the Resource Groups
// Tagging API, covering applications and job runs -- see
// emrserverless.InMemoryBackend.TaggedResources' doc comment for why sessions are
// excluded.
func wireTaggingEmrServerless(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	if h, ok := reg.(*emrserverlessbackend.Handler); ok {
		wireStdRegionalTagging[*emrserverlessbackend.InMemoryBackend, emrserverlessbackend.TaggedEntry](
			bk, "emr-serverless", emrServerlessResourceType,
			func(region string) any { return h.BackendFor(region) })
	}
}

// emrServerlessResourceType derives the resource-type string for an EMR Serverless
// ARN. Its resource segment leads with a "/" ("/applications/{id}" or
// "/applications/{id}/jobruns/{id}" -- see InMemoryBackend.applicationARN/jobRunARN),
// unlike the "type/id" shape common.ResourceTypeFromARN/nestedResourceType expect, so this
// strips it before reading segments.
func emrServerlessResourceType(resourceARN string) string {
	parts := strings.SplitN(resourceARN, ":", common.ARNFieldCount)
	if len(parts) != common.ARNFieldCount {
		return "emr-serverless"
	}

	segs := strings.Split(strings.TrimPrefix(parts[common.ARNFieldCount-1], "/"), "/")

	switch {
	case len(segs) == nestedResourceARNSegmentCount:
		return "emr-serverless:" + segs[2]
	case len(segs) >= emrServerlessFlatResourceSegmentCount:
		return "emr-serverless:" + segs[0]
	default:
		return "emr-serverless"
	}
}

// emrServerlessFlatResourceSegmentCount is the minimum "/"-delimited segment count
// ("applications", "{id}") of a flat, non-nested EMR Serverless resource ARN.
const emrServerlessFlatResourceSegmentCount = 2

// wireTaggingACM wires the ACM backend into the Resource Groups Tagging API, covering
// every resource kind its own generic TagResource/UntagResource/ListTagsForResource ops
// accept (see acm.Handler.resolveTaggableResourceArn's doc comment): certificate,
// acme-endpoint, acme-external-account-binding, acme-domain-validation. acme-account is
// excluded -- it has no Tags field and no create-via-API path (botocore 1.43.56,
// acm/2015-12-08/service-2.json.gz has no CreateAcmeAccount operation), matching real ACM.
// Certificate, acme-endpoint, and its two nested kinds all share the "acm" ARN service
// token; nestedResourceType tells the flat kinds (certificate/{id}, acme-endpoint/{id})
// apart from the two nested under an owning endpoint (acme-endpoint/{epId}/acme-.../{id}).
func wireTaggingACM(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*acmbackend.Handler)
	if !ok {
		return
	}

	wireTaggingCtxARNResources(
		bk, "acm",
		func(arnStr string) string { return nestedResourceType(arnStr, "acm") },
		func() []common.TaggedARNEntry { return taggedEntries(h.TaggedResources()) },
		func(ctx context.Context) []common.TaggedARNEntry { return taggedEntries(h.InventoryResources(ctx)) },
		h.TagResource,
		h.UntagResource,
	)
}

// wireTaggingSSOAdmin wires the SSO Admin backend into the Resource Groups Tagging API,
// covering the four resource kinds its own TaggableResourceArn pattern documents
// (botocore 1.43.56, sso-admin/2020-07-20/service-2.json.gz): instance, permission set,
// application, trusted token issuer. SSO Admin's own TagResource/UntagResource are keyed
// by (instanceArn, resourceArn), not the bare resourceArn the tagging aggregator deals
// in, so the tag/untag closures below call InstanceArnForResource first to bridge the two.
func wireTaggingSSOAdmin(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*ssoadminbackend.Handler)
	if !ok {
		return
	}

	wireRegionalTagging(bk, regionalTagSpec[*ssoadminbackend.InMemoryBackend]{
		arnService:     "sso",
		resourceTypeOf: arnResourceType("sso"),
		backendFor: regionalBackendFor[*ssoadminbackend.InMemoryBackend](
			func(region string) any { return h.BackendFor(region) }),
		list: func(b *ssoadminbackend.InMemoryBackend) []common.TaggedARNEntry {
			return taggedEntries(b.TaggedResources())
		},
		inventory: func(b *ssoadminbackend.InMemoryBackend) []common.TaggedARNEntry {
			return taggedEntries(b.InventoryResources())
		},
		tag: func(b *ssoadminbackend.InMemoryBackend, _ context.Context, arnStr string, tags map[string]string) error {
			instanceArn, found := b.InstanceArnForResource(arnStr)
			if !found {
				return ssoadminbackend.ErrInstanceNotFound
			}

			return b.TagResource(instanceArn, arnStr, tags)
		},
		untag: func(b *ssoadminbackend.InMemoryBackend, _ context.Context, arnStr string, keys []string) error {
			instanceArn, found := b.InstanceArnForResource(arnStr)
			if !found {
				return ssoadminbackend.ErrInstanceNotFound
			}

			return b.UntagResource(instanceArn, arnStr, keys)
		},
	})
}

// apigwStageARNSegs is the "/"-delimited segment count of a nested API Gateway
// stage ARN's resource path ("restapis/{id}/stages/{name}"), the only nested
// kind among API Gateway's seven taggable resources (see
// services/apigateway/tags.go's resolveTaggableARN).
const apigwStageARNSegs = 4

// apigatewayResourceType derives the resource-type string for an API Gateway
// ARN. API Gateway ARNs carry no account segment and their resource portion is
// a leading-slash path ("/restapis/{id}[/stages/{name}]"), which is exactly
// what GetResources documents each resource type as embedding -- so neither
// common.ResourceTypeFromARN (its first "/"-or-":" split would read the leading slash
// itself as the type) nor nestedResourceType fits; this mirrors
// resolveTaggableARN's own "::" + "/" parsing instead.
func apigatewayResourceType(resourceARN string) string {
	_, path, ok := strings.Cut(resourceARN, "::")
	if !ok {
		return "apigateway"
	}

	segs := strings.Split(strings.TrimPrefix(path, "/"), "/")
	if len(segs) == 0 || segs[0] == "" {
		return "apigateway"
	}

	if len(segs) >= apigwStageARNSegs && segs[0] == "restapis" && segs[2] == "stages" {
		return "apigateway:restapis/stages"
	}

	return "apigateway:" + segs[0]
}

// wireTaggingAPIGateway wires the API Gateway backend into the Resource Groups
// Tagging API, covering all seven resource kinds its own generic
// TagResource/UntagResource/GetResourceTags ops accept (RestApi, Stage, ApiKey,
// DomainName, UsagePlan, VpcLink, ClientCertificate -- confirmed against the
// AWS-documented taggable resource list at
// https://docs.aws.amazon.com/apigateway/latest/developerguide/
// apigateway-tagging-supported-resources.html, and against botocore 1.43.56
// apigateway/2015-07-09/service-2.json.gz's RestApi/Stage/ApiKey/DomainName/
// UsagePlan/VpcLink/ClientCertificate shapes, all of which carry a tags
// member). Stages nest under their owning REST API's ARN
// ("/restapis/{id}/stages/{name}"), hence apigatewayResourceType rather than a
// plain first-segment split.
func wireTaggingAPIGateway(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*apigwbackend.Handler)
	if !ok {
		return
	}

	apigwBk, ok := h.Backend.(*apigwbackend.InMemoryBackend)
	if !ok {
		return
	}

	wireTaggingARNResources(
		bk, "apigateway",
		apigatewayResourceType,
		func() []common.TaggedARNEntry { return taggedEntries(apigwBk.TaggedResources()) },
		func(_ context.Context) []common.TaggedARNEntry { return taggedEntries(apigwBk.InventoryResources()) },
		apigwBk.TagResource,
		apigwBk.UntagResource,
	)
}

// wireTaggingOrganizations wires the Organizations backend into the Resource
// Groups Tagging API, covering the four resource kinds real TagResource
// documents (account, root, organizational unit, policy -- see the AWS
// Organizations API reference for TagResource: its ResourceId pattern has no
// branch for an organization ID). The organization resource itself is
// deliberately excluded even though gopherstack's own local TagResource
// permits tagging it (services/organizations/store.go's
// resourceExistsLocked treats b.org.ID as valid) -- real AWS Organizations has
// no way to tag the organization resource. Organizations' own tag store is
// keyed by an internal resourceID, not an ARN (services/organizations/
// tags.go), so TagResourceByARN/UntagResourceByARN/TaggedResources bridge the
// two; every stored resource already carries its own ARN precomputed at
// creation time, so no new ARN-building logic was needed here.
func wireTaggingOrganizations(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*organizationsbackend.Handler)
	if !ok {
		return
	}

	orgBk, ok := h.Backend.(*organizationsbackend.InMemoryBackend)
	if !ok {
		return
	}

	wireTaggingARNResources(
		bk, "organizations",
		func(arnStr string) string { return common.ResourceTypeFromARN(arnStr, "organizations") },
		func() []common.TaggedARNEntry { return taggedEntries(orgBk.TaggedResources()) },
		func(_ context.Context) []common.TaggedARNEntry { return taggedEntries(orgBk.InventoryResources()) },
		orgBk.TagResourceByARN,
		orgBk.UntagResourceByARN,
	)
}

// wireTaggingWorkMail wires the WorkMail backend into the Resource Groups Tagging API.
// Organizations are flat ("organization/{id}") but users, groups, and resources nest
// one level under their owning organization ("organization/{id}/{user|group|resource}/
// {id}", confirmed against services/workmail/store.go's entityARN helper), so
// nestedResourceType derives the per-resource type.
func wireTaggingWorkMail(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*workmailbackend.Handler)
	if !ok {
		return
	}

	wmBk, ok := h.Backend.(*workmailbackend.InMemoryBackend)
	if !ok {
		return
	}

	wireTaggingARNResources(
		bk, "workmail",
		func(arn string) string { return nestedResourceType(arn, "workmail") },
		func() []common.TaggedARNEntry { return taggedEntries(wmBk.TaggedResources()) },
		func(_ context.Context) []common.TaggedARNEntry { return taggedEntries(wmBk.InventoryResources()) },
		func(arn string, tags map[string]string) error {
			return wmBk.TagResource(arn, common.MapToTagSlice(tags, func(k, v string) workmailbackend.Tag {
				return workmailbackend.Tag{Key: k, Value: v}
			}))
		},
		wmBk.UntagResource,
	)
}

// wireTaggingPinpoint wires the Pinpoint backend into the Resource Groups Tagging API.
// Its ARN service namespace is "mobiletargeting", not "pinpoint" (confirmed against
// every arn.Build call site in services/pinpoint). Apps and templates are flat, but
// campaigns/journeys/segments nest one level under their owning app
// ("apps/{appId}/{campaigns|journeys|segments}/{id}"), so nestedResourceType derives
// the per-resource type. Export/import jobs also build "apps/..." ARNs but are never
// entered into the tag index (see TaggedResources' doc comment), so they never surface.
func wireTaggingPinpoint(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	if h, ok := reg.(*pinpointbackend.Handler); ok {
		wireStdRegionalTagging[*pinpointbackend.InMemoryBackend, pinpointbackend.TaggedEntry](
			bk, "mobiletargeting", func(arn string) string { return nestedResourceType(arn, "mobiletargeting") },
			func(region string) any { return h.BackendFor(region) })
	}
}

// wireTaggingApplicationAutoScaling wires the Application Auto Scaling backend into
// the Resource Groups Tagging API. Scalable targets build ARNs under the real
// "application-autoscaling" namespace (services/applicationautoscaling/
// scalable_targets.go), while scheduled actions and scaling policies build ARNs under
// "autoscaling" instead (matching real AWS's own historical split) -- but
// TagResource/ListTagsForResource/UntagResource only ever resolve scalable targets
// (see TaggedResources' doc comment), so only the "application-autoscaling" namespace
// is wired, with a constant resource type since it is the only taggable kind.
func wireTaggingApplicationAutoScaling(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	if h, ok := reg.(*applicationautoscalingbackend.Handler); ok {
		wireStdRegionalTagging[*applicationautoscalingbackend.InMemoryBackend, applicationautoscalingbackend.TaggedEntry](
			bk,
			"application-autoscaling",
			constantResourceType("application-autoscaling:scalable-target"),
			func(region string) any { return h.BackendFor(region) },
		)
	}
}

// wireTaggingCodeArtifact wires the CodeArtifact backend into the Resource Groups
// Tagging API. Domains, repositories, and package groups are each their own top-level
// "type/id"-shaped ARN (confirmed against every arn.Build call site in the package,
// including repository's "repository/{domain}/{repo}" and package-group's
// "package-group/{domain}{pattern}" -- both still resolve correctly since
// common.ResourceTypeFromARN reads only up to the first "/"), so common.ResourceTypeFromARN derives
// the per-resource type. TagResource/UntagResource take a context (used for region
// resolution), so this uses wireTaggingCtxARNResources.
func wireTaggingCodeArtifact(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*codeartifactbackend.Handler)
	if !ok {
		return
	}

	caBk := h.Backend
	if caBk == nil {
		return
	}

	wireTaggingCtxARNResources(
		bk, "codeartifact",
		func(arn string) string { return common.ResourceTypeFromARN(arn, "codeartifact") },
		func() []common.TaggedARNEntry { return taggedEntries(caBk.TaggedResources()) },
		func(_ context.Context) []common.TaggedARNEntry { return taggedEntries(caBk.InventoryResources()) },
		caBk.TagResource,
		caBk.UntagResource,
	)
}

// wireTaggingCleanRooms wires the Clean Rooms backend into the Resource Groups
// Tagging API. Collaborations, memberships, and configured tables are flat, but
// configured-table associations, ID namespace associations, configured-audience-model
// associations, analysis templates, privacy budget templates, ID mapping tables, and
// intermediate tables all nest one level under their owning membership
// ("membership/{id}/{kind}/{id}", confirmed against every arn.Build call site in the
// package), so nestedResourceType derives the per-resource type.
func wireTaggingCleanRooms(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	if h, ok := reg.(*cleanroomsbackend.Handler); ok {
		wireStdRegionalTagging[*cleanroomsbackend.InMemoryBackend, cleanroomsbackend.TaggedEntry](
			bk, "cleanrooms", func(arn string) string { return nestedResourceType(arn, "cleanrooms") },
			func(region string) any { return h.BackendFor(region) })
	}
}

// wireTaggingAppMesh wires the App Mesh backend into the Resource Groups Tagging API.
// See appmeshResourceType's doc comment for why mesh sub-resources need their own
// derivation rather than common.ResourceTypeFromARN or nestedResourceType.
func wireTaggingAppMesh(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	if h, ok := reg.(*appmeshbackend.Handler); ok {
		wireStdRegionalTagging[*appmeshbackend.InMemoryBackend, appmeshbackend.TaggedEntry](
			bk, "appmesh", appmeshResourceType,
			func(region string) any { return h.BackendFor(region) })
	}
}

// wireTaggingPersonalize wires the Personalize backend into the Resource Groups
// Tagging API. It keeps tags for every resource kind it supports (dataset groups,
// datasets, schemas, solutions, solution versions, campaigns, event trackers, filters,
// recommenders, metric attributions, and jobs) in one flat ARN-keyed lookup, each its
// own top-level "type/id" segment (confirmed against services/personalize/store.go's
// personalizeARN helper), so common.ResourceTypeFromARN derives the per-resource type.
func wireTaggingPersonalize(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	if h, ok := reg.(*personalizebackend.Handler); ok {
		wireStdRegionalTagging[*personalizebackend.InMemoryBackend, personalizebackend.TaggedEntry](
			bk, "personalize", arnResourceType("personalize"),
			func(region string) any { return h.BackendFor(region) })
	}
}

// wireTaggingSESv2 wires the SESv2 backend into the Resource Groups Tagging API. Its
// ARN service namespace is "ses", not "sesv2" (confirmed against
// services/sesv2/deliverability.go and tenants.go's arn.Build call sites -- SESv2
// identities and tenants share the same "ses" namespace SES v1 uses for the same
// underlying resources). Identities and tenants are each their own flat "type/id" ARN,
// so common.ResourceTypeFromARN derives the per-resource type. services/ses (SES v1) builds
// no ARNs of its own today, so there is no shared-namespace ownership collision to
// guard against yet -- unlike kinesisanalytics v1/v2, see this issue's notes.
func wireTaggingSESv2(bk resourcegroupstaggingapibackend.StorageBackend, sesReg service.Registerable) {
	if h, ok := sesReg.(*sesv2backend.Handler); ok {
		wireStdRegionalTagging[*sesv2backend.InMemoryBackend, sesv2backend.TaggedEntry](
			bk, "ses", arnResourceType("ses"),
			func(region string) any { return h.RegionHandler(region).Backend })
	}
}

// wireTaggingXRay wires the X-Ray backend into the Resource Groups Tagging API.
// resourceExists (services/xray/tags.go) only accepts group and sampling-rule ARNs,
// each its own flat "type/.../id" segment (group ARNs carry a hardcoded "default"
// scope segment, "group/default/{name}", but common.ResourceTypeFromARN still derives
// "xray:group" correctly since it reads only up to the first "/"), so
// common.ResourceTypeFromARN derives the per-resource type.
func wireTaggingXRay(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	if h, ok := reg.(*xraybackend.Handler); ok {
		wireStdRegionalTagging[*xraybackend.InMemoryBackend, xraybackend.TaggedEntry](
			bk, "xray", arnResourceType("xray"),
			func(region string) any { return h.BackendFor(region) })
	}
}

// wireTaggingAWSConfig wires the AWS Config backend into the Resource Groups Tagging
// API. Its ARN service namespace is "config", not "awsconfig" (confirmed against
// services/awsconfig's recorderArn/connectorArn helpers, which hand-build
// "arn:aws:config:..." rather than using pkgs/arn). Configuration recorders and
// connectors are each their own flat "type/id" ARN, so common.ResourceTypeFromARN derives the
// per-resource type.
func wireTaggingAWSConfig(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*awsconfigbackend.Handler)
	if !ok {
		return
	}

	wireRegionalTagging(bk, regionalTagSpec[*awsconfigbackend.InMemoryBackend]{
		arnService:     "config",
		resourceTypeOf: arnResourceType("config"),
		backendFor:     h.BackendFor,
		backendForCtx: func(ctx context.Context, region string) *awsconfigbackend.InMemoryBackend {
			return h.BackendForAccount(awsmeta.Account(ctx), region)
		},
		list: func(b *awsconfigbackend.InMemoryBackend) []common.TaggedARNEntry {
			return taggedEntries(b.TaggedResources())
		},
		inventory: func(b *awsconfigbackend.InMemoryBackend) []common.TaggedARNEntry {
			return taggedEntries(b.InventoryResources())
		},
		tag: func(b *awsconfigbackend.InMemoryBackend, _ context.Context, arn string, tags map[string]string) error {
			return b.TagResource(arn, common.MapToTagSlice(tags, func(k, v string) awsconfigbackend.Tag {
				return awsconfigbackend.Tag{Key: k, Value: v}
			}))
		},
		untag: func(b *awsconfigbackend.InMemoryBackend, _ context.Context, arn string, keys []string) error {
			return b.UntagResource(arn, keys)
		},
	})
}

// wireTaggingScheduler wires the EventBridge Scheduler backend into the Resource
// Groups Tagging API. Schedules and schedule groups are each their own flat "type/..."
// ARN -- a schedule's ARN is "schedule/{group}/{name}" (3 segments, still a single
// kind since the group name is a namespacing prefix, not a second nested resource
// kind), so common.ResourceTypeFromARN derives the per-resource type.
// TagResource/UntagResource take a context (used for region resolution), so this uses
// wireTaggingCtxARNResources.
func wireTaggingScheduler(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*schedulerbackend.Handler)
	if !ok {
		return
	}

	schBk, ok := h.Backend.(*schedulerbackend.InMemoryBackend)
	if !ok {
		return
	}

	wireTaggingCtxARNResources(
		bk, "scheduler",
		func(arn string) string { return common.ResourceTypeFromARN(arn, "scheduler") },
		func() []common.TaggedARNEntry { return taggedEntries(schBk.TaggedResources()) },
		func(_ context.Context) []common.TaggedARNEntry { return taggedEntries(schBk.InventoryResources()) },
		schBk.TagResource,
		schBk.UntagResource,
	)
}

// wireTaggingCE wires the Cost Explorer backend into the Resource Groups Tagging API.
// CE keeps tags for cost categories, anomaly monitors, and anomaly subscriptions in
// three separate stores, each with a flat "type/id" ARN (e.g. "costcategory/{name}",
// "anomalymonitor/{id}", "anomalysubscription/{id}"), so common.ResourceTypeFromARN derives
// the per-resource type. The provider's registered name is "Ce" (see
// services/ce/provider.go), but its ARNs use the real AWS "ce" service namespace.
func wireTaggingCE(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*cebackend.Handler)
	if !ok {
		return
	}

	ceBk := h.Backend
	if ceBk == nil {
		return
	}

	wireTaggingARNResources(
		bk, "ce",
		func(arn string) string { return common.ResourceTypeFromARN(arn, "ce") },
		func() []common.TaggedARNEntry { return taggedEntries(ceBk.TaggedResources()) },
		func(_ context.Context) []common.TaggedARNEntry { return taggedEntries(ceBk.InventoryResources()) },
		ceBk.TagResource,
		ceBk.UntagResource,
	)
}

// wireTaggingMediaPackage wires the MediaPackage backend into the Resource Groups
// Tagging API. MediaPackage keeps tags for channels and origin endpoints
// ("channels/{id}", "origin_endpoints/{id}", see resourceTypeChannel/
// resourceTypeOriginEndpoint in services/mediapackage/store.go) in one flat ARN-keyed
// map, so common.ResourceTypeFromARN derives the per-resource type.
func wireTaggingMediaPackage(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	if h, ok := reg.(*mediapackagebackend.Handler); ok {
		wireStdRegionalTagging[*mediapackagebackend.InMemoryBackend, mediapackagebackend.TaggedEntry](
			bk, "mediapackage", arnResourceType("mediapackage"),
			func(region string) any { return h.BackendFor(region) })
	}
}

// wireTaggingSWF wires the SWF backend into the Resource Groups Tagging API. SWF tags
// only domains, whose ARN resource segment is "/domain/{name}" with a leading slash
// (see swfARNRegex) -- common.ResourceTypeFromARN would treat that leading slash as an empty
// type, so this uses a constant resource type instead.
func wireTaggingSWF(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	if h, ok := reg.(*swfbackend.Handler); ok {
		wireStdRegionalTagging[*swfbackend.InMemoryBackend, swfbackend.TaggedEntry](
			bk, "swf", constantResourceType("swf:domain"),
			func(region string) any { return h.BackendFor(region) })
	}
}

// wireTaggingFIS wires the FIS backend into the Resource Groups Tagging API. FIS tags
// the account's safety lever, experiment templates, and experiments, each with a flat
// "type/id" ARN ("safety-lever", "experiment-template/{id}", "experiment/{id}"), so
// common.ResourceTypeFromARN derives the per-resource type.
func wireTaggingFIS(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*fisbackend.Handler)
	if !ok {
		return
	}

	fisBk, ok := h.Backend.(*fisbackend.InMemoryBackend)
	if !ok {
		return
	}

	wireTaggingARNResources(
		bk, "fis",
		func(arn string) string { return common.ResourceTypeFromARN(arn, "fis") },
		func() []common.TaggedARNEntry { return taggedEntries(fisBk.TaggedResources()) },
		func(_ context.Context) []common.TaggedARNEntry { return taggedEntries(fisBk.InventoryResources()) },
		fisBk.TagResource,
		fisBk.UntagResource,
	)
}

// wireTaggingCodeConnections wires the CodeConnections backend into the Resource
// Groups Tagging API. CodeConnections tags connections, hosts, and repository links,
// each with a flat "type/..." ARN ("connection/{id}", "host/{name}/{id8}",
// "repository-link/{id}"), so common.ResourceTypeFromARN derives the per-resource type from
// the first segment (the extra segments on host ARNs are part of the identifier, not
// a distinct nested kind).
func wireTaggingCodeConnections(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*codeconnectionsbackend.Handler)
	if !ok {
		return
	}

	ccBk := h.Backend
	if ccBk == nil {
		return
	}

	wireTaggingCtxARNResources(
		bk, "codeconnections",
		func(arn string) string { return common.ResourceTypeFromARN(arn, "codeconnections") },
		func() []common.TaggedARNEntry { return taggedEntries(ccBk.TaggedResources()) },
		func(_ context.Context) []common.TaggedARNEntry { return taggedEntries(ccBk.InventoryResources()) },
		ccBk.TagResource,
		ccBk.UntagResource,
	)
}

// wireTaggingMediaStore wires the MediaStore backend into the Resource Groups Tagging
// API. MediaStore tags only containers ("container/{name}", see containerARN), a
// single resource kind, so this uses a constant resource type.
func wireTaggingMediaStore(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*mediastorebackend.Handler)
	if !ok {
		return
	}

	msBk, ok := h.Backend.(*mediastorebackend.InMemoryBackend)
	if !ok {
		return
	}

	wireTaggingCtxARNResources(
		bk, "mediastore", constantResourceType("mediastore:container"),
		func() []common.TaggedARNEntry { return taggedEntries(msBk.TaggedResources()) },
		func(_ context.Context) []common.TaggedARNEntry { return taggedEntries(msBk.InventoryResources()) },
		msBk.TagResource,
		msBk.UntagResource,
	)
}

// wireTaggingMWAA wires the MWAA backend into the Resource Groups Tagging API. MWAA
// tags only environments ("environment/{name}", see envARN callers), a single resource
// kind, so this uses a constant resource type. MWAA's ARNs use the real AWS "airflow"
// service namespace, not "mwaa" (see the arn.Build calls in services/mwaa).
func wireTaggingMWAA(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*mwaabackend.Handler)
	if !ok {
		return
	}

	mwaaBk, ok := h.Backend.(*mwaabackend.InMemoryBackend)
	if !ok {
		return
	}

	wireTaggingCtxARNResources(
		bk, "airflow", constantResourceType("airflow:environment"),
		func() []common.TaggedARNEntry { return taggedEntries(mwaaBk.TaggedResources()) },
		func(_ context.Context) []common.TaggedARNEntry { return taggedEntries(mwaaBk.InventoryResources()) },
		mwaaBk.TagResource,
		mwaaBk.UntagResource,
	)
}

// wireTaggingPipes wires the Pipes backend into the Resource Groups Tagging API. Pipes
// tags only pipes ("pipe/{name}", see pipeARN), a single resource kind, so this uses a
// constant resource type.
func wireTaggingPipes(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*pipesbackend.Handler)
	if !ok {
		return
	}

	pipesBk := h.Backend
	if pipesBk == nil {
		return
	}

	wireTaggingCtxARNResources(
		bk, "pipes", constantResourceType("pipes:pipe"),
		func() []common.TaggedARNEntry { return taggedEntries(pipesBk.TaggedResources()) },
		func(_ context.Context) []common.TaggedARNEntry { return taggedEntries(pipesBk.InventoryResources()) },
		pipesBk.TagResource,
		pipesBk.UntagResource,
	)
}

// wireTaggingMacie2 wires the Macie2 backend into the Resource Groups Tagging API.
// Macie2 tags allow lists, custom data identifiers, findings filters, and
// classification jobs (all flat "type/id" ARNs, see InMemoryBackend.isKnownARN and
// each resource's own arn.Build call site), so common.ResourceTypeFromARN derives the
// per-resource type.
func wireTaggingMacie2(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	if h, ok := reg.(*macie2backend.Handler); ok {
		wireStdRegionalTagging[*macie2backend.InMemoryBackend, macie2backend.TaggedEntry](
			bk, "macie2", arnResourceType("macie2"),
			func(region string) any { return h.BackendFor(region) })
	}
}

// wireTaggingManagedBlockchain wires the Managed Blockchain backend into the Resource
// Groups Tagging API. It tags networks, members, nodes, and accessors (all flat
// "type/id" ARNs, e.g. "networks/{id}", see each resource's own arn.Build call site --
// note the plural resource-type segments), so common.ResourceTypeFromARN derives the
// per-resource type. Invitations carry no Tags field and are never returned.
func wireTaggingManagedBlockchain(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	if h, ok := reg.(*managedblockchainbackend.Handler); ok {
		wireStdRegionalTagging[*managedblockchainbackend.InMemoryBackend, managedblockchainbackend.TaggedEntry](
			bk, "managedblockchain", arnResourceType("managedblockchain"),
			func(region string) any { return h.BackendFor(region) })
	}
}

// wireTaggingMediaConvert wires the MediaConvert backend into the Resource Groups
// Tagging API. It tags job templates, jobs, presets, and queues (all flat "type/id"
// ARNs, e.g. "jobTemplates/{name}", see each resource's own arn.Build call site), so
// common.ResourceTypeFromARN derives the per-resource type. MediaConvert's own
// TagResource/UntagResource return no error, unlike wireTaggingARNResources' tagFn/
// untagFn shape, so they are wrapped below.
func wireTaggingMediaConvert(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*mediaconvertbackend.Handler)
	if !ok {
		return
	}

	wireRegionalTagging(bk, regionalTagSpec[*mediaconvertbackend.InMemoryBackend]{
		arnService:     "mediaconvert",
		resourceTypeOf: arnResourceType("mediaconvert"),
		backendFor: regionalBackendFor[*mediaconvertbackend.InMemoryBackend](
			func(region string) any { return h.BackendFor(region) }),
		list: func(b *mediaconvertbackend.InMemoryBackend) []common.TaggedARNEntry {
			return taggedEntries(b.TaggedResources())
		},
		inventory: func(b *mediaconvertbackend.InMemoryBackend) []common.TaggedARNEntry {
			return taggedEntries(b.InventoryResources())
		},
		tag: func(b *mediaconvertbackend.InMemoryBackend, _ context.Context, arn string, tags map[string]string) error {
			b.TagResource(arn, tags)

			return nil
		},
		untag: func(b *mediaconvertbackend.InMemoryBackend, _ context.Context, arn string, keys []string) error {
			b.UntagResource(arn, keys)

			return nil
		},
	})
}

// wireTaggingDataSync wires the DataSync backend into the Resource Groups Tagging API.
// It tags agents, locations, and tasks (all flat "type/id" ARNs, see store.go's
// agentARN/locationARN/taskARN), so common.ResourceTypeFromARN derives the per-resource type.
// Task executions build a nested "task/{id}/execution/{id}" ARN but isKnownResource
// never recognizes execution ARNs, so they can never be tagged and never appear here.
func wireTaggingDataSync(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	if h, ok := reg.(*datasyncbackend.Handler); ok {
		wireStdRegionalTagging[*datasyncbackend.InMemoryBackend, datasyncbackend.TaggedEntry](
			bk, "datasync", arnResourceType("datasync"),
			func(region string) any { return h.BackendFor(region) })
	}
}

// wireTaggingCodeDeploy wires the CodeDeploy backend into the Resource Groups Tagging
// API. It tags applications and deployment groups, whose ARNs use a colon (not slash)
// before the resource segment ("application:{name}", "deploymentgroup:{app}/{group}",
// see ApplicationARN/DeploymentGroupARN) -- common.ResourceTypeFromARN handles both "/" and
// ":" separators, so it still derives the per-resource type correctly.
func wireTaggingCodeDeploy(bk resourcegroupstaggingapibackend.StorageBackend, cdReg service.Registerable) {
	if h, ok := cdReg.(*codedeploybackend.Handler); ok {
		wireStdRegionalTagging[*codedeploybackend.InMemoryBackend, codedeploybackend.TaggedEntry](
			bk, "codedeploy", arnResourceType("codedeploy"),
			func(region string) any { return h.RegionHandler(region).Backend })
	}
}

// wireTaggingInspector2 wires the Inspector2 backend into the Resource Groups Tagging
// API. Findings filters are the only resource kind reachable through TaggedResources
// (resourceExists only recognizes filter ARNs or an ARN already present in the tag
// store, and only CreateFilter seeds the tag store at creation time), giving a flat
// "filter/{id}" ARN, so common.ResourceTypeFromARN derives the per-resource type.
func wireTaggingInspector2(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	if h, ok := reg.(*inspector2backend.Handler); ok {
		wireStdRegionalTagging[*inspector2backend.InMemoryBackend, inspector2backend.TaggedEntry](
			bk, "inspector2", arnResourceType("inspector2"),
			func(region string) any { return h.BackendFor(region) })
	}
}

// wireGlueRAMPolicyShares connects glue's PutResourcePolicy/DeleteResourcePolicy to RAM
// so a hybrid (EnableHybrid=TRUE) cross-account resource policy creates, updates, or
// removes a real RAM CREATED_FROM_POLICY resource share, instead of
// PromoteResourceShareCreatedFromPolicy's featureSet state machine being permanently
// unreachable (gopherstack-kvyy: no backend path ever created a CREATED_FROM_POLICY
// share).
func wireGlueRAMPolicyShares(glueReg, ramReg service.Registerable) {
	glueH, ok := glueReg.(*gluebackend.Handler)
	if !ok {
		return
	}

	glueBk, ok := glueH.Backend.(*gluebackend.InMemoryBackend)
	if !ok {
		return
	}

	ramH, ok := ramReg.(*rambackend.Handler)
	if !ok {
		return
	}

	ramBk, ok := ramH.Backend.(*rambackend.InMemoryBackend)
	if !ok {
		return
	}

	glueBk.SetResourceShareCreator(&glueRAMShareAdapter{backend: ramBk})
}

// glueRAMShareAdapter adapts the RAM backend to glue.ResourceShareCreator.
type glueRAMShareAdapter struct {
	backend *rambackend.InMemoryBackend
}

func (a *glueRAMShareAdapter) PutPolicyBasedShare(resourceARN string, principals, actions []string) error {
	return a.backend.PutPolicyBasedShare(resourceARN, principals, actions)
}

func (a *glueRAMShareAdapter) DeletePolicyBasedShare(resourceARN string) error {
	return a.backend.DeletePolicyBasedShare(resourceARN)
}

// wireTaggingRAM wires the RAM backend into the Resource Groups Tagging API.
// Real RAM's TagResource only tags resource shares (confirmed against
// resourceShares.Get in ram/tags.go -- permission and invitation ARNs, also
// built via arn.Build in ram/permissions.go and ram/share_invitations.go, are
// never checked), so this uses a constant resource type rather than
// common.ResourceTypeFromARN.
func wireTaggingRAM(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	if h, ok := reg.(*rambackend.Handler); ok {
		wireStdRegionalTagging[*rambackend.InMemoryBackend, rambackend.TaggedEntry](
			bk, "ram", constantResourceType("ram:resource-share"),
			func(region string) any { return h.BackendFor(region) })
	}
}

// wireTaggingRekognition wires the Rekognition backend into the Resource
// Groups Tagging API. It tags collections, stream processors, and project
// versions (all flat "type/id" ARNs, see rekognition/tags.go's resourceExists
// doc comment), so common.ResourceTypeFromARN derives the per-resource type. Bare
// project ARNs (arn.Build in rekognition/projects.go) are never accepted --
// only a project *version* ARN is taggable, matching the real API.
func wireTaggingRekognition(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	if h, ok := reg.(*rekognitionbackend.Handler); ok {
		wireStdRegionalTagging[*rekognitionbackend.InMemoryBackend, rekognitionbackend.TaggedEntry](
			bk, "rekognition", arnResourceType("rekognition"),
			func(region string) any { return h.BackendFor(region) })
	}
}

// wireTaggingTranslate wires the Translate backend into the Resource Groups
// Tagging API. It tags terminologies and parallel data (flat "type/id" ARNs,
// see translate/terminologies.go and translate/parallel_data.go's arn.Build
// call sites), so common.ResourceTypeFromARN derives the per-resource type.
func wireTaggingTranslate(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	if h, ok := reg.(*translatebackend.Handler); ok {
		wireStdRegionalTagging[*translatebackend.InMemoryBackend, translatebackend.TaggedEntry](
			bk, "translate", arnResourceType("translate"),
			func(region string) any { return h.BackendFor(region) })
	}
}

// wireTaggingAppStream wires the AppStream backend into the Resource Groups
// Tagging API. It tags every flat "type/id" ARN kind AppStream seeds into its
// tag store at creation time (stacks, app blocks, fleets, applications,
// images -- see appstream/tags.go's isKnownARN), so common.ResourceTypeFromARN
// derives the per-resource type. Directory configs and users build ARNs too
// (appstream/directory_configs.go, appstream/users.go) but are never seeded,
// so they can never be tagged and never appear here.
func wireTaggingAppStream(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	if h, ok := reg.(*appstreambackend.Handler); ok {
		wireStdRegionalTagging[*appstreambackend.InMemoryBackend, appstreambackend.TaggedEntry](
			bk, "appstream", arnResourceType("appstream"),
			func(region string) any { return h.BackendFor(region) })
	}
}

// wireTaggingMediaTailor wires the MediaTailor backend into the Resource
// Groups Tagging API. It tags playback configurations, channels, source
// locations, and functions (all flat "type/id" ARNs, see
// mediatailor/store.go's arn.Build call sites), so common.ResourceTypeFromARN
// derives the per-resource type.
func wireTaggingMediaTailor(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	if h, ok := reg.(*mediatailorbackend.Handler); ok {
		wireStdRegionalTagging[*mediatailorbackend.InMemoryBackend, mediatailorbackend.TaggedEntry](
			bk, "mediatailor", arnResourceType("mediatailor"),
			func(region string) any { return h.BackendFor(region) })
	}
}

// wireTaggingVPCLattice wires the VPC Lattice backend into the Resource
// Groups Tagging API. Its own ARN namespace is "vpc-lattice", not
// "vpclattice" (see vpclattice/store.go's arnService constant) -- the same
// class of trap as MWAA's "airflow" namespace. It tags many flat "type/id"
// resource kinds (service networks, services, target groups, listeners,
// rules, resource gateways/configurations, domain verifications,
// associations), so common.ResourceTypeFromARN derives the per-resource type.
func wireTaggingVPCLattice(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	if h, ok := reg.(*vpclatticebackend.Handler); ok {
		wireStdRegionalTagging[*vpclatticebackend.InMemoryBackend, vpclatticebackend.TaggedEntry](
			bk, "vpc-lattice", arnResourceType("vpc-lattice"),
			func(region string) any { return h.BackendFor(region) })
	}
}

// codepipelineResourceType derives the resource-type string for a CodePipeline
// ARN. Its flat tag store mixes two ARN shapes under one namespace: pipeline
// ARNs are a bare name with no "/" or ":" separator (arn.Build in
// codepipeline/store.go's buildPipelineARN), so common.ResourceTypeFromARN's fallback
// returns the service alone ("codepipeline"); webhook ARNs carry a
// "webhook:{name}" resource segment (buildWebhookARN), which
// common.ResourceTypeFromARN already parses correctly into "codepipeline:webhook".
// This turns the pipeline fallback into an explicit "codepipeline:pipeline" so
// the two kinds are never conflated under one bare type string.
func codepipelineResourceType(resourceARN string) string {
	t := common.ResourceTypeFromARN(resourceARN, "codepipeline")
	if t == "codepipeline" {
		return "codepipeline:pipeline"
	}

	return t
}

// wireTaggingCodePipeline wires the CodePipeline backend into the Resource
// Groups Tagging API. TagResource/UntagResource take a context.Context
// (region is resolved from it, see codepipeline/store.go's getRegion) and a
// []Tag rather than a bare map, so the tagger closure below adapts the shape.
func wireTaggingCodePipeline(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*codepipelinebackend.Handler)
	if !ok {
		return
	}

	cpBk := h.Backend
	if cpBk == nil {
		return
	}

	wireTaggingCtxARNResources(
		bk, "codepipeline", codepipelineResourceType,
		func() []common.TaggedARNEntry { return taggedEntries(cpBk.TaggedResources()) },
		func(_ context.Context) []common.TaggedARNEntry { return taggedEntries(cpBk.InventoryResources()) },
		func(ctx context.Context, arnStr string, newTags map[string]string) error {
			tagList := make([]codepipelinebackend.Tag, 0, len(newTags))
			for k, v := range newTags {
				tagList = append(tagList, codepipelinebackend.Tag{Key: k, Value: v})
			}

			return cpBk.TagResource(ctx, arnStr, tagList)
		},
		cpBk.UntagResource,
	)
}

// wireTaggingKinesisAnalyticsV2 wires the Kinesis Data Analytics v2 backend
// into the Resource Groups Tagging API. Its ARN namespace is "kinesisanalytics"
// (see kinesisanalyticsv2/tags.go's findByARN callers and the shared
// arn.Build("kinesisanalytics", ...) call site), not "kinesisanalyticsv2" --
// the same trap class as MWAA/VPC-Lattice. This namespace is also used by the
// separate, still-unwired kinesisanalytics (v1) service; wiring both would
// need the same registration-order ownership check as wireTaggingDocDB/
// wireTaggingNeptune use for their shared "rds" namespace. Only application
// ARNs exist ("application/{name}"), so this uses a constant resource type.
func wireTaggingKinesisAnalyticsV2(bk resourcegroupstaggingapibackend.StorageBackend, reg service.Registerable) {
	h, ok := reg.(*kinesisanalyticsv2backend.Handler)
	if !ok {
		return
	}

	kaBk, ok := h.Backend.(*kinesisanalyticsv2backend.InMemoryBackend)
	if !ok {
		return
	}

	wireTaggingCtxARNResources(
		bk, "kinesisanalytics", constantResourceType("kinesisanalytics:application"),
		func() []common.TaggedARNEntry { return taggedEntries(kaBk.TaggedResources()) },
		func(_ context.Context) []common.TaggedARNEntry { return taggedEntries(kaBk.InventoryResources()) },
		func(ctx context.Context, arnStr string, newTags map[string]string) error {
			tagList := make([]kinesisanalyticsv2backend.Tag, 0, len(newTags))
			for k, v := range newTags {
				tagList = append(tagList, kinesisanalyticsv2backend.Tag{Key: k, Value: v})
			}

			return kaBk.TagResource(ctx, arnStr, tagList)
		},
		kaBk.UntagResource,
	)
}
