package cloudformation

import (
	"time"

	"github.com/blackbirdworks/gopherstack/pkgs/config"
	"github.com/blackbirdworks/gopherstack/pkgs/service"

	accessanalyzerbackend "github.com/blackbirdworks/gopherstack/services/accessanalyzer"
	acmbackend "github.com/blackbirdworks/gopherstack/services/acm"
	amplifybackend "github.com/blackbirdworks/gopherstack/services/amplify"
	apigwbackend "github.com/blackbirdworks/gopherstack/services/apigateway"
	apigatewayv2backend "github.com/blackbirdworks/gopherstack/services/apigatewayv2"
	appconfigbackend "github.com/blackbirdworks/gopherstack/services/appconfig"
	appintegrationsbackend "github.com/blackbirdworks/gopherstack/services/appintegrations"
	appautoscalingbackend "github.com/blackbirdworks/gopherstack/services/applicationautoscaling"
	appsyncbackend "github.com/blackbirdworks/gopherstack/services/appsync"
	athenabackend "github.com/blackbirdworks/gopherstack/services/athena"
	autoscalingbackend "github.com/blackbirdworks/gopherstack/services/autoscaling"
	awsconfigbackend "github.com/blackbirdworks/gopherstack/services/awsconfig"
	batchbackend "github.com/blackbirdworks/gopherstack/services/batch"
	cloudfrontbackend "github.com/blackbirdworks/gopherstack/services/cloudfront"
	cloudhsmv2backend "github.com/blackbirdworks/gopherstack/services/cloudhsmv2"
	cloudtrailbackend "github.com/blackbirdworks/gopherstack/services/cloudtrail"
	cloudwatchbackend "github.com/blackbirdworks/gopherstack/services/cloudwatch"
	cwlogsbackend "github.com/blackbirdworks/gopherstack/services/cloudwatchlogs"
	codeartifactbackend "github.com/blackbirdworks/gopherstack/services/codeartifact"
	codebuildbackend "github.com/blackbirdworks/gopherstack/services/codebuild"
	codedeploybackend "github.com/blackbirdworks/gopherstack/services/codedeploy"
	codegurureviewerbackend "github.com/blackbirdworks/gopherstack/services/codegurureviewer"
	codepipelinebackend "github.com/blackbirdworks/gopherstack/services/codepipeline"
	cognitoidentitybackend "github.com/blackbirdworks/gopherstack/services/cognitoidentity"
	cognitoidpbackend "github.com/blackbirdworks/gopherstack/services/cognitoidp"
	connectbackend "github.com/blackbirdworks/gopherstack/services/connect"
	datasyncbackend "github.com/blackbirdworks/gopherstack/services/datasync"
	directconnectbackend "github.com/blackbirdworks/gopherstack/services/directconnect"
	docdbbackend "github.com/blackbirdworks/gopherstack/services/docdb"
	ddbbackend "github.com/blackbirdworks/gopherstack/services/dynamodb"
	ec2backend "github.com/blackbirdworks/gopherstack/services/ec2"
	ecrbackend "github.com/blackbirdworks/gopherstack/services/ecr"
	ecrpublicbackend "github.com/blackbirdworks/gopherstack/services/ecrpublic"
	ecsbackend "github.com/blackbirdworks/gopherstack/services/ecs"
	efsbackend "github.com/blackbirdworks/gopherstack/services/efs"
	eksbackend "github.com/blackbirdworks/gopherstack/services/eks"
	elasticachebackend "github.com/blackbirdworks/gopherstack/services/elasticache"
	emrbackend "github.com/blackbirdworks/gopherstack/services/emr"
	ebbackend "github.com/blackbirdworks/gopherstack/services/eventbridge"
	firehosebackend "github.com/blackbirdworks/gopherstack/services/firehose"
	gluebackend "github.com/blackbirdworks/gopherstack/services/glue"
	guarddutybackend "github.com/blackbirdworks/gopherstack/services/guardduty"
	iambackend "github.com/blackbirdworks/gopherstack/services/iam"
	iotbackend "github.com/blackbirdworks/gopherstack/services/iot"
	kafkabackend "github.com/blackbirdworks/gopherstack/services/kafka"
	kafkaconnectbackend "github.com/blackbirdworks/gopherstack/services/kafkaconnect"
	kinesisbackend "github.com/blackbirdworks/gopherstack/services/kinesis"
	kinesisvideobackend "github.com/blackbirdworks/gopherstack/services/kinesisvideo"
	kmsbackend "github.com/blackbirdworks/gopherstack/services/kms"
	lambdabackend "github.com/blackbirdworks/gopherstack/services/lambda"
	lambdawebbackend "github.com/blackbirdworks/gopherstack/services/lambdaweb"
	macie2backend "github.com/blackbirdworks/gopherstack/services/macie2"
	neptunebackend "github.com/blackbirdworks/gopherstack/services/neptune"
	networkmanagerbackend "github.com/blackbirdworks/gopherstack/services/networkmanager"
	oambackend "github.com/blackbirdworks/gopherstack/services/oam"
	opensearchbackend "github.com/blackbirdworks/gopherstack/services/opensearch"
	pipesbackend "github.com/blackbirdworks/gopherstack/services/pipes"
	rdsbackend "github.com/blackbirdworks/gopherstack/services/rds"
	redshiftbackend "github.com/blackbirdworks/gopherstack/services/redshift"
	route53backend "github.com/blackbirdworks/gopherstack/services/route53"
	route53resolverbackend "github.com/blackbirdworks/gopherstack/services/route53resolver"
	rumbackend "github.com/blackbirdworks/gopherstack/services/rum"
	s3backend "github.com/blackbirdworks/gopherstack/services/s3"
	sagemakerbackend "github.com/blackbirdworks/gopherstack/services/sagemaker"
	schedulerbackend "github.com/blackbirdworks/gopherstack/services/scheduler"
	secretsmanagerbackend "github.com/blackbirdworks/gopherstack/services/secretsmanager"
	servicediscoverybackend "github.com/blackbirdworks/gopherstack/services/servicediscovery"
	sesbackend "github.com/blackbirdworks/gopherstack/services/ses"
	snsbackend "github.com/blackbirdworks/gopherstack/services/sns"
	sqsbackend "github.com/blackbirdworks/gopherstack/services/sqs"
	ssmbackend "github.com/blackbirdworks/gopherstack/services/ssm"
	sfnbackend "github.com/blackbirdworks/gopherstack/services/stepfunctions"
	swfbackend "github.com/blackbirdworks/gopherstack/services/swf"
	transferbackend "github.com/blackbirdworks/gopherstack/services/transfer"

	backupbackend "github.com/blackbirdworks/gopherstack/services/backup"
	"github.com/blackbirdworks/gopherstack/services/bedrockruntime"
	elbv2backend "github.com/blackbirdworks/gopherstack/services/elbv2"
	"github.com/blackbirdworks/gopherstack/services/memorydb"
	wafv2backend "github.com/blackbirdworks/gopherstack/services/wafv2"
)

// BackendsProvider is a private interface to extract service backends for resource creation.
type BackendsProvider interface {
	GetDynamoDBHandler() service.Registerable
	GetS3Handler() service.Registerable
	GetSQSHandler() service.Registerable
	GetSNSHandler() service.Registerable
	GetSSMHandler() service.Registerable
	GetKMSHandler() service.Registerable
	GetSecretsManagerHandler() service.Registerable
	GetLambdaHandler() service.Registerable
	GetEventBridgeHandler() service.Registerable
	GetStepFunctionsHandler() service.Registerable
	GetCloudWatchLogsHandler() service.Registerable
	GetAPIGatewayHandler() service.Registerable
	GetIAMHandler() service.Registerable
	GetEC2Handler() service.Registerable
	GetKinesisHandler() service.Registerable
	GetCloudWatchHandler() service.Registerable
	GetRoute53Handler() service.Registerable
	GetElastiCacheHandler() service.Registerable
	GetSchedulerHandler() service.Registerable
	GetRDSHandler() service.Registerable
	GetECSHandler() service.Registerable
	GetECRHandler() service.Registerable
	GetRedshiftHandler() service.Registerable
	GetOpenSearchHandler() service.Registerable
	GetFirehoseHandler() service.Registerable
	GetRoute53ResolverHandler() service.Registerable
	GetSWFHandler() service.Registerable
	GetAppSyncHandler() service.Registerable
	GetSESHandler() service.Registerable
	GetACMHandler() service.Registerable
	GetCognitoIDPHandler() service.Registerable
	// Phase-3 handlers
	GetEKSHandler() service.Registerable
	GetEFSHandler() service.Registerable
	GetBatchHandler() service.Registerable
	GetCloudFrontHandler() service.Registerable
	GetAutoscalingHandler() service.Registerable
	GetApplicationAutoscalingHandler() service.Registerable
	GetAPIGatewayV2Handler() service.Registerable
	GetCodeBuildHandler() service.Registerable
	GetGlueHandler() service.Registerable
	GetNeptuneHandler() service.Registerable
	GetKafkaHandler() service.Registerable
	GetTransferHandler() service.Registerable
	GetCloudTrailHandler() service.Registerable
	GetCodePipelineHandler() service.Registerable
	GetIoTHandler() service.Registerable
	GetPipesHandler() service.Registerable
	GetEMRHandler() service.Registerable
	GetBedrockHandler() service.Registerable
	GetBedrockRuntimeHandler() service.Registerable
	GetMemoryDBHandler() service.Registerable
	GetCloudControlHandler() service.Registerable
	GetCeHandler() service.Registerable
	GetDMSHandler() service.Registerable
	GetCodeArtifactHandler() service.Registerable
	GetCodeConnectionsHandler() service.Registerable
	GetCodeCommitHandler() service.Registerable
	GetCodeDeployHandler() service.Registerable
	GetCodeStarConnectionsHandler() service.Registerable
	GetDynamoDBStreamsHandler() service.Registerable
	GetElasticbeanstalkHandler() service.Registerable
	GetDocDBHandler() service.Registerable
	GetFISHandler() service.Registerable
	GetIdentityStoreHandler() service.Registerable
	GetCognitoIdentityHandler() service.Registerable
	GetWafv2Handler() service.Registerable
	GetELBv2Handler() service.Registerable
	GetBackupHandler() service.Registerable
	GetResilienceHubHandler() service.Registerable
	GetServiceDiscoveryHandler() service.Registerable
	GetAWSConfigHandler() service.Registerable
	GetSageMakerHandler() service.Registerable
	GetAthenaHandler() service.Registerable
	GetDataSyncHandler() service.Registerable
	GetAppConfigHandler() service.Registerable
	GetMacie2Handler() service.Registerable
	GetGuardDutyHandler() service.Registerable
	GetAccessAnalyzerHandler() service.Registerable
	GetAmplifyHandler() service.Registerable
	GetKinesisVideoHandler() service.Registerable
	GetLambdaWebHandler() service.Registerable
	GetECRPublicHandler() service.Registerable
	GetKafkaConnectHandler() service.Registerable
	GetRUMHandler() service.Registerable
	GetOAMHandler() service.Registerable
	GetAppIntegrationsHandler() service.Registerable
	GetCodeGuruReviewerHandler() service.Registerable
	GetConnectHandler() service.Registerable
	GetCloudHSMV2Handler() service.Registerable
	GetGlobalConfig() *config.GlobalConfig
}

// Provider implements service.Provider for the CloudFormation service.
type Provider struct{}

// Name returns the logical name of the provider.
func (p *Provider) Name() string { return "CloudFormation" }

// extractBackends initializes service backends from the given BackendsProvider.
func extractBackends(bp BackendsProvider) *ServiceBackends {
	cfg := bp.GetGlobalConfig()
	backends := &ServiceBackends{
		AccountID: cfg.GetAccountID(),
		Region:    cfg.GetRegion(),
	}

	extractCoreBackends(bp, backends)
	extractAllServiceBackends(bp, backends)

	return backends
}

// extractCoreBackends populates the core service backends (DynamoDB, S3, SQS, etc.).
func extractCoreBackends(bp BackendsProvider, backends *ServiceBackends) {
	backends.DynamoDB, _ = getHandler[*ddbbackend.DynamoDBHandler](bp.GetDynamoDBHandler())
	backends.S3, _ = getHandler[*s3backend.S3Handler](bp.GetS3Handler())
	backends.SQS, _ = getHandler[*sqsbackend.Handler](bp.GetSQSHandler())
	backends.SNS, _ = getHandler[*snsbackend.Handler](bp.GetSNSHandler())
	backends.SSM, _ = getHandler[*ssmbackend.Handler](bp.GetSSMHandler())
	backends.KMS, _ = getHandler[*kmsbackend.Handler](bp.GetKMSHandler())
	backends.SecretsManager, _ = getHandler[*secretsmanagerbackend.Handler](bp.GetSecretsManagerHandler())
	// Added handlers for dynamic ref resolution and resource provisioning
	backends.MemoryDB, _ = getHandler[*memorydb.Handler](bp.GetMemoryDBHandler())
	backends.WAFv2, _ = getHandler[*wafv2backend.Handler](bp.GetWafv2Handler())
	backends.ELBv2, _ = getHandler[*elbv2backend.Handler](bp.GetELBv2Handler())
	backends.Backup, _ = getHandler[*backupbackend.Handler](bp.GetBackupHandler())
	backends.BedrockRuntime, _ = getHandler[*bedrockruntime.Handler](bp.GetBedrockRuntimeHandler())
	backends.ResilienceHub, _ = getHandler[ResilienceHubBackend](bp.GetResilienceHubHandler())
	backends.ServiceDiscovery, _ = getHandler[*servicediscoverybackend.Handler](bp.GetServiceDiscoveryHandler())
	backends.CodeDeploy, _ = getHandler[*codedeploybackend.Handler](bp.GetCodeDeployHandler())
	backends.AWSConfig, _ = getHandler[*awsconfigbackend.Handler](bp.GetAWSConfigHandler())
	backends.SageMaker, _ = getHandler[*sagemakerbackend.Handler](bp.GetSageMakerHandler())
	backends.Athena, _ = getHandler[*athenabackend.Handler](bp.GetAthenaHandler())
	backends.CodeArtifact, _ = getHandler[*codeartifactbackend.Handler](bp.GetCodeArtifactHandler())
	backends.DataSync, _ = getHandler[*datasyncbackend.Handler](bp.GetDataSyncHandler())
	backends.AppConfig, _ = getHandler[*appconfigbackend.Handler](bp.GetAppConfigHandler())
	backends.Macie2, _ = getHandler[*macie2backend.Handler](bp.GetMacie2Handler())
	backends.GuardDuty, _ = getHandler[*guarddutybackend.Handler](bp.GetGuardDutyHandler())
	backends.AccessAnalyzer, _ = getHandler[*accessanalyzerbackend.Handler](bp.GetAccessAnalyzerHandler())
	backends.Amplify, _ = getHandler[*amplifybackend.Handler](bp.GetAmplifyHandler())
	backends.KinesisVideo, _ = getHandler[*kinesisvideobackend.Handler](bp.GetKinesisVideoHandler())
	backends.LambdaWeb, _ = getHandler[*lambdawebbackend.Handler](bp.GetLambdaWebHandler())
	backends.ECRPublic, _ = getHandler[*ecrpublicbackend.Handler](bp.GetECRPublicHandler())
	backends.KafkaConnect, _ = getHandler[*kafkaconnectbackend.Handler](bp.GetKafkaConnectHandler())
	backends.RUM, _ = getHandler[*rumbackend.Handler](bp.GetRUMHandler())
	backends.OAM, _ = getHandler[*oambackend.Handler](bp.GetOAMHandler())
	backends.AppIntegrations, _ = getHandler[*appintegrationsbackend.Handler](bp.GetAppIntegrationsHandler())
	backends.CodeGuruReviewer, _ = getHandler[*codegurureviewerbackend.Handler](bp.GetCodeGuruReviewerHandler())
	backends.Connect, _ = getHandler[*connectbackend.Handler](bp.GetConnectHandler())
	backends.CloudHSMV2, _ = getHandler[*cloudhsmv2backend.Handler](bp.GetCloudHSMV2Handler())
}

// extractAllServiceBackends populates all extended and phase-2 service backends.
func extractAllServiceBackends(bp BackendsProvider, backends *ServiceBackends) {
	// Extended backends (Lambda, IAM, EC2, etc.)
	backends.Lambda, _ = getHandler[*lambdabackend.Handler](bp.GetLambdaHandler())
	backends.EventBridge, _ = getHandler[*ebbackend.Handler](bp.GetEventBridgeHandler())
	backends.StepFunctions, _ = getHandler[*sfnbackend.Handler](bp.GetStepFunctionsHandler())
	backends.CloudWatchLogs, _ = getHandler[*cwlogsbackend.Handler](bp.GetCloudWatchLogsHandler())
	backends.APIGateway, _ = getHandler[*apigwbackend.Handler](bp.GetAPIGatewayHandler())
	backends.IAM, _ = getHandler[*iambackend.Handler](bp.GetIAMHandler())
	backends.EC2, _ = getHandler[*ec2backend.Handler](bp.GetEC2Handler())
	backends.Kinesis, _ = getHandler[*kinesisbackend.Handler](bp.GetKinesisHandler())
	backends.CloudWatch, _ = getHandler[*cloudwatchbackend.Handler](bp.GetCloudWatchHandler())
	backends.Route53, _ = getHandler[*route53backend.Handler](bp.GetRoute53Handler())
	backends.ElastiCache, _ = getHandler[*elasticachebackend.Handler](bp.GetElastiCacheHandler())
	backends.Scheduler, _ = getHandler[*schedulerbackend.Handler](bp.GetSchedulerHandler())
	// Phase-2 backends (RDS, ECS, ECR, etc.)
	backends.RDS, _ = getHandler[*rdsbackend.Handler](bp.GetRDSHandler())
	backends.ECS, _ = getHandler[*ecsbackend.Handler](bp.GetECSHandler())
	backends.ECR, _ = getHandler[*ecrbackend.Handler](bp.GetECRHandler())
	backends.Redshift, _ = getHandler[*redshiftbackend.Handler](bp.GetRedshiftHandler())
	backends.OpenSearch, _ = getHandler[*opensearchbackend.Handler](bp.GetOpenSearchHandler())
	backends.Firehose, _ = getHandler[*firehosebackend.Handler](bp.GetFirehoseHandler())
	backends.Route53Resolver, _ = getHandler[*route53resolverbackend.Handler](bp.GetRoute53ResolverHandler())
	backends.SWF, _ = getHandler[*swfbackend.Handler](bp.GetSWFHandler())
	backends.AppSync, _ = getHandler[*appsyncbackend.Handler](bp.GetAppSyncHandler())
	backends.SES, _ = getHandler[*sesbackend.Handler](bp.GetSESHandler())
	backends.ACM, _ = getHandler[*acmbackend.Handler](bp.GetACMHandler())
	backends.CognitoIDP, _ = getHandler[*cognitoidpbackend.Handler](bp.GetCognitoIDPHandler())
	backends.CognitoIdentity, _ = getHandler[*cognitoidentitybackend.Handler](bp.GetCognitoIdentityHandler())
	// Phase-3 backends (EKS, EFS, Batch, CloudFront, AutoScaling, etc.)
	backends.EKS, _ = getHandler[*eksbackend.Handler](bp.GetEKSHandler())
	backends.EFS, _ = getHandler[*efsbackend.Handler](bp.GetEFSHandler())
	backends.Batch, _ = getHandler[*batchbackend.Handler](bp.GetBatchHandler())
	backends.CloudFront, _ = getHandler[*cloudfrontbackend.Handler](bp.GetCloudFrontHandler())
	backends.Autoscaling, _ = getHandler[*autoscalingbackend.Handler](bp.GetAutoscalingHandler())
	backends.AppAutoScaling, _ = getHandler[*appautoscalingbackend.Handler](bp.GetApplicationAutoscalingHandler())
	backends.APIGatewayV2, _ = getHandler[*apigatewayv2backend.Handler](bp.GetAPIGatewayV2Handler())
	backends.CodeBuild, _ = getHandler[*codebuildbackend.Handler](bp.GetCodeBuildHandler())
	backends.Glue, _ = getHandler[*gluebackend.Handler](bp.GetGlueHandler())
	backends.DocDB, _ = getHandler[*docdbbackend.Handler](bp.GetDocDBHandler())
	backends.Neptune, _ = getHandler[*neptunebackend.Handler](bp.GetNeptuneHandler())
	backends.Kafka, _ = getHandler[*kafkabackend.Handler](bp.GetKafkaHandler())
	backends.Transfer, _ = getHandler[*transferbackend.Handler](bp.GetTransferHandler())
	backends.CloudTrail, _ = getHandler[*cloudtrailbackend.Handler](bp.GetCloudTrailHandler())
	backends.CodePipeline, _ = getHandler[*codepipelinebackend.Handler](bp.GetCodePipelineHandler())
	backends.IoT, _ = getHandler[*iotbackend.Handler](bp.GetIoTHandler())
	backends.Pipes, _ = getHandler[*pipesbackend.Handler](bp.GetPipesHandler())
	backends.EMR, _ = getHandler[*emrbackend.Handler](bp.GetEMRHandler())

	if dp, ok := bp.(directConnectProvider); ok {
		backends.DirectConnect, _ = getHandler[*directconnectbackend.Handler](dp.GetDirectConnectHandler())
	}

	if np, ok := bp.(networkManagerProvider); ok {
		backends.NetworkManager, _ = getHandler[*networkmanagerbackend.Handler](np.GetNetworkManagerHandler())
	}
}

// networkManagerProvider is the optional BackendsProvider extension that exposes the Network Manager handler.
type networkManagerProvider interface {
	GetNetworkManagerHandler() service.Registerable
}

// directConnectProvider is the optional BackendsProvider extension that exposes the Direct Connect handler.
type directConnectProvider interface {
	GetDirectConnectHandler() service.Registerable
}

// getHandler asserts h to type T; returns zero value and false if h is nil or the wrong type.
func getHandler[T any](h service.Registerable) (T, bool) {
	if h == nil {
		var zero T

		return zero, false
	}

	v, ok := h.(T)

	return v, ok
}

// PropertyValidationConfig is the optional config extension that toggles
// resource property validation.
type PropertyValidationConfig interface {
	GetCloudFormationValidateProperties() bool
}

// ProvisioningDelayConfig is the optional config extension that sets how long
// each stack step stays *_IN_PROGRESS; zero completes stacks instantly.
type ProvisioningDelayConfig interface {
	GetCloudFormationProvisioningDelay() time.Duration
}

// Init initializes the CloudFormation service backend and handler.
//
//nolint:ireturn,nolintlint // architecturally required to return interface
func (p *Provider) Init(ctx *service.AppContext) (service.Registerable, error) {
	accountID := MockAccountID
	region := MockRegion

	var backends *ServiceBackends

	if bp, isBP := ctx.Config.(BackendsProvider); isBP {
		backends = extractBackends(bp)
		accountID = backends.AccountID
		region = backends.Region
	} else if cp, isCP := ctx.Config.(config.Provider); isCP {
		cfg := cp.GetGlobalConfig()
		accountID = cfg.GetAccountID()
		region = cfg.GetRegion()
	}

	if backends != nil {
		backends.WaitConditions = NewWaitConditionStore()
		backends.MacroRegistry = NewMacroRegistry()
	}

	creator := NewResourceCreator(backends)
	backend := NewInMemoryBackendWithConfig(accountID, region, creator)
	if dc, ok := ctx.Config.(ProvisioningDelayConfig); ok {
		backend.SetProvisioningDelay(dc.GetCloudFormationProvisioningDelay())
	}

	if pc, ok := ctx.Config.(PropertyValidationConfig); ok {
		backend.SetPropertyValidation(pc.GetCloudFormationValidateProperties())
	}

	handler := NewHandler(backend)
	handler.EnableRegions()

	return handler, nil
}
