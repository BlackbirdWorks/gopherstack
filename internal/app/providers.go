package app

import (
	"slices"

	"github.com/blackbirdworks/gopherstack/pkgs/service"
	accessanalyzerbackend "github.com/blackbirdworks/gopherstack/services/accessanalyzer"
	accountbackend "github.com/blackbirdworks/gopherstack/services/account"
	acmbackend "github.com/blackbirdworks/gopherstack/services/acm"
	acmpcabackend "github.com/blackbirdworks/gopherstack/services/acmpca"
	ampbackend "github.com/blackbirdworks/gopherstack/services/amp"
	amplifybackend "github.com/blackbirdworks/gopherstack/services/amplify"
	apigwbackend "github.com/blackbirdworks/gopherstack/services/apigateway"
	apigwmgmtbackend "github.com/blackbirdworks/gopherstack/services/apigatewaymanagementapi"
	apigwv2backend "github.com/blackbirdworks/gopherstack/services/apigatewayv2"
	appconfigbackend "github.com/blackbirdworks/gopherstack/services/appconfig"
	appconfigdatabackend "github.com/blackbirdworks/gopherstack/services/appconfigdata"
	appintegrationsbackend "github.com/blackbirdworks/gopherstack/services/appintegrations"
	applicationautoscalingbackend "github.com/blackbirdworks/gopherstack/services/applicationautoscaling"
	appmeshbackend "github.com/blackbirdworks/gopherstack/services/appmesh"
	apprunnerbackend "github.com/blackbirdworks/gopherstack/services/apprunner"
	appstreambackend "github.com/blackbirdworks/gopherstack/services/appstream"
	appsyncbackend "github.com/blackbirdworks/gopherstack/services/appsync"
	arczonalshiftbackend "github.com/blackbirdworks/gopherstack/services/arczonalshift"
	athenabackend "github.com/blackbirdworks/gopherstack/services/athena"
	autoscalingbackend "github.com/blackbirdworks/gopherstack/services/autoscaling"
	awsconfigbackend "github.com/blackbirdworks/gopherstack/services/awsconfig"
	azureappconfigbackend "github.com/blackbirdworks/gopherstack/services/azureappconfig"
	azurearmbackend "github.com/blackbirdworks/gopherstack/services/azurearm"
	azureblobbackend "github.com/blackbirdworks/gopherstack/services/azureblob"
	azureacrbackend "github.com/blackbirdworks/gopherstack/services/azurecontainerregistry"
	azureeventgridbackend "github.com/blackbirdworks/gopherstack/services/azureeventgrid"
	azureeventhubsbackend "github.com/blackbirdworks/gopherstack/services/azureeventhubs"
	azurefilebackend "github.com/blackbirdworks/gopherstack/services/azurefile"
	azurefunctionsbackend "github.com/blackbirdworks/gopherstack/services/azurefunctions"
	azuregraphbackend "github.com/blackbirdworks/gopherstack/services/azuregraph"
	azurekeyvaultbackend "github.com/blackbirdworks/gopherstack/services/azurekeyvault"
	azuremonitorbackend "github.com/blackbirdworks/gopherstack/services/azuremonitor"
	azurequeuebackend "github.com/blackbirdworks/gopherstack/services/azurequeue"
	azureredisbackend "github.com/blackbirdworks/gopherstack/services/azureredis"
	azuresearchbackend "github.com/blackbirdworks/gopherstack/services/azuresearch"
	azureservicebusbackend "github.com/blackbirdworks/gopherstack/services/azureservicebus"
	azuresqlbackend "github.com/blackbirdworks/gopherstack/services/azuresql"
	azurestoragevhostbackend "github.com/blackbirdworks/gopherstack/services/azurestoragevhost"
	azuretablebackend "github.com/blackbirdworks/gopherstack/services/azuretable"
	backupbackend "github.com/blackbirdworks/gopherstack/services/backup"
	batchbackend "github.com/blackbirdworks/gopherstack/services/batch"
	bcmdataexportsbackend "github.com/blackbirdworks/gopherstack/services/bcmdataexports"
	bedrockbackend "github.com/blackbirdworks/gopherstack/services/bedrock"
	bedrockagentbackend "github.com/blackbirdworks/gopherstack/services/bedrockagent"
	agentcorebackend "github.com/blackbirdworks/gopherstack/services/bedrockagentcore"
	bedrockagentcorecontrolbackend "github.com/blackbirdworks/gopherstack/services/bedrockagentcorecontrol"
	bedrockruntimebackend "github.com/blackbirdworks/gopherstack/services/bedrockruntime"
	budgetsbackend "github.com/blackbirdworks/gopherstack/services/budgets"
	cebackend "github.com/blackbirdworks/gopherstack/services/ce"
	cleanroomsbackend "github.com/blackbirdworks/gopherstack/services/cleanrooms"
	cloudcontrolbackend "github.com/blackbirdworks/gopherstack/services/cloudcontrol"
	cloudfrontbackend "github.com/blackbirdworks/gopherstack/services/cloudfront"
	cfkvsbackend "github.com/blackbirdworks/gopherstack/services/cloudfrontkeyvaluestore"
	cloudhsmv2backend "github.com/blackbirdworks/gopherstack/services/cloudhsmv2"
	cloudtrailbackend "github.com/blackbirdworks/gopherstack/services/cloudtrail"
	cwbackend "github.com/blackbirdworks/gopherstack/services/cloudwatch"
	cwlogsbackend "github.com/blackbirdworks/gopherstack/services/cloudwatchlogs"
	codeartifactbackend "github.com/blackbirdworks/gopherstack/services/codeartifact"
	codebuildbackend "github.com/blackbirdworks/gopherstack/services/codebuild"
	codecommitbackend "github.com/blackbirdworks/gopherstack/services/codecommit"
	codeconnectionsbackend "github.com/blackbirdworks/gopherstack/services/codeconnections"
	codedeploybackend "github.com/blackbirdworks/gopherstack/services/codedeploy"
	codegurureviewerbackend "github.com/blackbirdworks/gopherstack/services/codegurureviewer"
	codepipelinebackend "github.com/blackbirdworks/gopherstack/services/codepipeline"
	codestarconnectionsbackend "github.com/blackbirdworks/gopherstack/services/codestarconnections"
	cognitoidentitybackend "github.com/blackbirdworks/gopherstack/services/cognitoidentity"
	cognitoidpbackend "github.com/blackbirdworks/gopherstack/services/cognitoidp"
	comprehendbackend "github.com/blackbirdworks/gopherstack/services/comprehend"
	connectbackend "github.com/blackbirdworks/gopherstack/services/connect"
	cosmosdbbackend "github.com/blackbirdworks/gopherstack/services/cosmosdb"
	curbackend "github.com/blackbirdworks/gopherstack/services/cur"
	databrewbackend "github.com/blackbirdworks/gopherstack/services/databrew"
	datasyncbackend "github.com/blackbirdworks/gopherstack/services/datasync"
	daxbackend "github.com/blackbirdworks/gopherstack/services/dax"
	detectivebackend "github.com/blackbirdworks/gopherstack/services/detective"
	directconnectbackend "github.com/blackbirdworks/gopherstack/services/directconnect"
	directoryservicebackend "github.com/blackbirdworks/gopherstack/services/directoryservice"
	dlmbackend "github.com/blackbirdworks/gopherstack/services/dlm"
	dmsbackend "github.com/blackbirdworks/gopherstack/services/dms"
	docdbbackend "github.com/blackbirdworks/gopherstack/services/docdb"
	dsqlbackend "github.com/blackbirdworks/gopherstack/services/dsql"
	ddbbackend "github.com/blackbirdworks/gopherstack/services/dynamodb"
	dynamodbstreamsbackend "github.com/blackbirdworks/gopherstack/services/dynamodbstreams"
	ec2backend "github.com/blackbirdworks/gopherstack/services/ec2"
	ecrbackend "github.com/blackbirdworks/gopherstack/services/ecr"
	ecrpublicbackend "github.com/blackbirdworks/gopherstack/services/ecrpublic"
	ecsbackend "github.com/blackbirdworks/gopherstack/services/ecs"
	efsbackend "github.com/blackbirdworks/gopherstack/services/efs"
	eksbackend "github.com/blackbirdworks/gopherstack/services/eks"
	elasticachebackend "github.com/blackbirdworks/gopherstack/services/elasticache"
	elasticbeanstalkbackend "github.com/blackbirdworks/gopherstack/services/elasticbeanstalk"
	elasticsearchbackend "github.com/blackbirdworks/gopherstack/services/elasticsearch"
	elbbackend "github.com/blackbirdworks/gopherstack/services/elb"
	elbv2backend "github.com/blackbirdworks/gopherstack/services/elbv2"
	emrbackend "github.com/blackbirdworks/gopherstack/services/emr"
	emrserverlessbackend "github.com/blackbirdworks/gopherstack/services/emrserverless"
	ebbackend "github.com/blackbirdworks/gopherstack/services/eventbridge"
	firehosebackend "github.com/blackbirdworks/gopherstack/services/firehose"
	fisbackend "github.com/blackbirdworks/gopherstack/services/fis"
	forecastbackend "github.com/blackbirdworks/gopherstack/services/forecast"
	fsxbackend "github.com/blackbirdworks/gopherstack/services/fsx"
	gcpapigatewaybackend "github.com/blackbirdworks/gopherstack/services/gcpapigateway"
	gcparbackend "github.com/blackbirdworks/gopherstack/services/gcpartifactregistry"
	gcpbatchbackend "github.com/blackbirdworks/gopherstack/services/gcpbatch"
	gcpbigquerybackend "github.com/blackbirdworks/gopherstack/services/gcpbigquery"
	gcpbigtablebackend "github.com/blackbirdworks/gopherstack/services/gcpbigtable"
	gcpcloudbuildbackend "github.com/blackbirdworks/gopherstack/services/gcpcloudbuild"
	gcpcloudtasksbackend "github.com/blackbirdworks/gopherstack/services/gcpcloudtasks"
	gcpcomputebackend "github.com/blackbirdworks/gopherstack/services/gcpcompute"
	gcpcontainerbackend "github.com/blackbirdworks/gopherstack/services/gcpcontainer"
	gcpdatastorebackend "github.com/blackbirdworks/gopherstack/services/gcpdatastore"
	gcpdnsbackend "github.com/blackbirdworks/gopherstack/services/gcpdns"
	gcpeventarcbackend "github.com/blackbirdworks/gopherstack/services/gcpeventarc"
	gcpfirestorebackend "github.com/blackbirdworks/gopherstack/services/gcpfirestore"
	gcpfunctionsbackend "github.com/blackbirdworks/gopherstack/services/gcpfunctions"
	gcpiambackend "github.com/blackbirdworks/gopherstack/services/gcpiam"
	gcpidtkbackend "github.com/blackbirdworks/gopherstack/services/gcpidentitytoolkit"
	gcpkmsbackend "github.com/blackbirdworks/gopherstack/services/gcpkms"
	gcploggingbackend "github.com/blackbirdworks/gopherstack/services/gcplogging"
	gcpmonitoringbackend "github.com/blackbirdworks/gopherstack/services/gcpmonitoring"
	gcppubsubbackend "github.com/blackbirdworks/gopherstack/services/gcppubsub"
	gcpredisbackend "github.com/blackbirdworks/gopherstack/services/gcpredis"
	gcprmbackend "github.com/blackbirdworks/gopherstack/services/gcpresourcemanager"
	gcprunbackend "github.com/blackbirdworks/gopherstack/services/gcprun"
	gcpschedulerbackend "github.com/blackbirdworks/gopherstack/services/gcpscheduler"
	gcpsecretmanagerbackend "github.com/blackbirdworks/gopherstack/services/gcpsecretmanager"
	gcpspannerbackend "github.com/blackbirdworks/gopherstack/services/gcpspanner"
	gcpsqlbackend "github.com/blackbirdworks/gopherstack/services/gcpsql"
	gcpstoragebackend "github.com/blackbirdworks/gopherstack/services/gcpstorage"
	gcpworkflowsbackend "github.com/blackbirdworks/gopherstack/services/gcpworkflows"
	glacierbackend "github.com/blackbirdworks/gopherstack/services/glacier"
	globalacceleratorbackend "github.com/blackbirdworks/gopherstack/services/globalaccelerator"
	gluebackend "github.com/blackbirdworks/gopherstack/services/glue"
	grafanabackend "github.com/blackbirdworks/gopherstack/services/grafana"
	guarddutybackend "github.com/blackbirdworks/gopherstack/services/guardduty"
	iambackend "github.com/blackbirdworks/gopherstack/services/iam"
	identitystorebackend "github.com/blackbirdworks/gopherstack/services/identitystore"
	inspector2backend "github.com/blackbirdworks/gopherstack/services/inspector2"
	iotbackend "github.com/blackbirdworks/gopherstack/services/iot"
	iotanalyticsbackend "github.com/blackbirdworks/gopherstack/services/iotanalytics"
	iotdataplanebackend "github.com/blackbirdworks/gopherstack/services/iotdataplane"
	iotwirelessbackend "github.com/blackbirdworks/gopherstack/services/iotwireless"
	kafkabackend "github.com/blackbirdworks/gopherstack/services/kafka"
	kafkaconnectbackend "github.com/blackbirdworks/gopherstack/services/kafkaconnect"
	kinesisbackend "github.com/blackbirdworks/gopherstack/services/kinesis"
	kinesisanalyticsbackend "github.com/blackbirdworks/gopherstack/services/kinesisanalytics"
	kinesisanalyticsv2backend "github.com/blackbirdworks/gopherstack/services/kinesisanalyticsv2"
	kinesisvideobackend "github.com/blackbirdworks/gopherstack/services/kinesisvideo"
	kmsbackend "github.com/blackbirdworks/gopherstack/services/kms"
	lakeformationbackend "github.com/blackbirdworks/gopherstack/services/lakeformation"
	lambdabackend "github.com/blackbirdworks/gopherstack/services/lambda"
	lambdawebbackend "github.com/blackbirdworks/gopherstack/services/lambdaweb"
	lightsailbackend "github.com/blackbirdworks/gopherstack/services/lightsail"
	macie2backend "github.com/blackbirdworks/gopherstack/services/macie2"
	managedblockchainbackend "github.com/blackbirdworks/gopherstack/services/managedblockchain"
	marketplaceentitlementservicebackend "github.com/blackbirdworks/gopherstack/services/marketplaceentitlementservice"
	marketplacemeteringbackend "github.com/blackbirdworks/gopherstack/services/marketplacemetering"
	mediaconvertbackend "github.com/blackbirdworks/gopherstack/services/mediaconvert"
	medialivebackend "github.com/blackbirdworks/gopherstack/services/medialive"
	mediapackagebackend "github.com/blackbirdworks/gopherstack/services/mediapackage"
	mediastorebackend "github.com/blackbirdworks/gopherstack/services/mediastore"
	mediastoredatabackend "github.com/blackbirdworks/gopherstack/services/mediastoredata"
	mediatailorbackend "github.com/blackbirdworks/gopherstack/services/mediatailor"
	memorydbbackend "github.com/blackbirdworks/gopherstack/services/memorydb"
	mgnbackend "github.com/blackbirdworks/gopherstack/services/mgn"
	mqbackend "github.com/blackbirdworks/gopherstack/services/mq"
	mwaabackend "github.com/blackbirdworks/gopherstack/services/mwaa"
	neptunebackend "github.com/blackbirdworks/gopherstack/services/neptune"
	networkfirewallbackend "github.com/blackbirdworks/gopherstack/services/networkfirewall"
	networkmanagerbackend "github.com/blackbirdworks/gopherstack/services/networkmanager"
	networkmonitorbackend "github.com/blackbirdworks/gopherstack/services/networkmonitor"
	oambackend "github.com/blackbirdworks/gopherstack/services/oam"
	ociapigateway "github.com/blackbirdworks/gopherstack/services/ociapigateway"
	ociartifacts "github.com/blackbirdworks/gopherstack/services/ociartifacts"
	ocioke "github.com/blackbirdworks/gopherstack/services/ocicontainerengine"
	ocicontainerinstances "github.com/blackbirdworks/gopherstack/services/ocicontainerinstances"
	ocicorebackend "github.com/blackbirdworks/gopherstack/services/ocicore"
	ocidatabase "github.com/blackbirdworks/gopherstack/services/ocidatabase"
	ocidns "github.com/blackbirdworks/gopherstack/services/ocidns"
	ocievents "github.com/blackbirdworks/gopherstack/services/ocievents"
	ocifilestorage "github.com/blackbirdworks/gopherstack/services/ocifilestorage"
	ocifunctionsbackend "github.com/blackbirdworks/gopherstack/services/ocifunctions"
	ociidentitybackend "github.com/blackbirdworks/gopherstack/services/ociidentity"
	ociloadbalancer "github.com/blackbirdworks/gopherstack/services/ociloadbalancer"
	ocilogging "github.com/blackbirdworks/gopherstack/services/ocilogging"
	ocimonitoring "github.com/blackbirdworks/gopherstack/services/ocimonitoring"
	ocimysqlbackend "github.com/blackbirdworks/gopherstack/services/ocimysql"
	ocinosql "github.com/blackbirdworks/gopherstack/services/ocinosql"
	ocinotificationsbackend "github.com/blackbirdworks/gopherstack/services/ocinotifications"
	ociobjectstoragebackend "github.com/blackbirdworks/gopherstack/services/ociobjectstorage"
	ociqueuebackend "github.com/blackbirdworks/gopherstack/services/ociqueue"
	ocistreamingbackend "github.com/blackbirdworks/gopherstack/services/ocistreaming"
	ocivaultbackend "github.com/blackbirdworks/gopherstack/services/ocivault"
	omicsbackend "github.com/blackbirdworks/gopherstack/services/omics"
	opensearchbackend "github.com/blackbirdworks/gopherstack/services/opensearch"
	opsworksbackend "github.com/blackbirdworks/gopherstack/services/opsworks"
	organizationsbackend "github.com/blackbirdworks/gopherstack/services/organizations"
	outpostsbackend "github.com/blackbirdworks/gopherstack/services/outposts"
	personalizebackend "github.com/blackbirdworks/gopherstack/services/personalize"
	pinpointbackend "github.com/blackbirdworks/gopherstack/services/pinpoint"
	pipesbackend "github.com/blackbirdworks/gopherstack/services/pipes"
	pollybackend "github.com/blackbirdworks/gopherstack/services/polly"
	pricingbackend "github.com/blackbirdworks/gopherstack/services/pricing"
	quicksightbackend "github.com/blackbirdworks/gopherstack/services/quicksight"
	rambackend "github.com/blackbirdworks/gopherstack/services/ram"
	rdsbackend "github.com/blackbirdworks/gopherstack/services/rds"
	rdsdatabackend "github.com/blackbirdworks/gopherstack/services/rdsdata"
	redshiftbackend "github.com/blackbirdworks/gopherstack/services/redshift"
	redshiftdatabackend "github.com/blackbirdworks/gopherstack/services/redshiftdata"
	rekognitionbackend "github.com/blackbirdworks/gopherstack/services/rekognition"
	resiliencehubbackend "github.com/blackbirdworks/gopherstack/services/resiliencehub"
	resourceexplorer2backend "github.com/blackbirdworks/gopherstack/services/resourceexplorer2"
	resourcegroupsbackend "github.com/blackbirdworks/gopherstack/services/resourcegroups"
	resourcegroupstaggingapibackend "github.com/blackbirdworks/gopherstack/services/resourcegroupstaggingapi"
	rolesanywherebackend "github.com/blackbirdworks/gopherstack/services/rolesanywhere"
	route53backend "github.com/blackbirdworks/gopherstack/services/route53"
	route53recoveryclusterbackend "github.com/blackbirdworks/gopherstack/services/route53recoverycluster"
	route53recoverycontrolconfigbackend "github.com/blackbirdworks/gopherstack/services/route53recoverycontrolconfig"
	route53recoveryreadinessbackend "github.com/blackbirdworks/gopherstack/services/route53recoveryreadiness"
	route53resolverbackend "github.com/blackbirdworks/gopherstack/services/route53resolver"
	rumbackend "github.com/blackbirdworks/gopherstack/services/rum"
	s3backend "github.com/blackbirdworks/gopherstack/services/s3"
	s3controlbackend "github.com/blackbirdworks/gopherstack/services/s3control"
	s3filesbackend "github.com/blackbirdworks/gopherstack/services/s3files"
	s3tablesbackend "github.com/blackbirdworks/gopherstack/services/s3tables"
	s3vectorsbackend "github.com/blackbirdworks/gopherstack/services/s3vectors"
	sagemakerbackend "github.com/blackbirdworks/gopherstack/services/sagemaker"
	sagemakerruntimebackend "github.com/blackbirdworks/gopherstack/services/sagemakerruntime"
	schedulerbackend "github.com/blackbirdworks/gopherstack/services/scheduler"
	secretsmanagerbackend "github.com/blackbirdworks/gopherstack/services/secretsmanager"
	securityhubbackend "github.com/blackbirdworks/gopherstack/services/securityhub"
	serverlessrepobackend "github.com/blackbirdworks/gopherstack/services/serverlessrepo"
	servicecatalogbackend "github.com/blackbirdworks/gopherstack/services/servicecatalog"
	servicediscoverybackend "github.com/blackbirdworks/gopherstack/services/servicediscovery"
	servicequotasbackend "github.com/blackbirdworks/gopherstack/services/servicequotas"
	sesbackend "github.com/blackbirdworks/gopherstack/services/ses"
	sesv2backend "github.com/blackbirdworks/gopherstack/services/sesv2"
	shieldbackend "github.com/blackbirdworks/gopherstack/services/shield"
	signinbackend "github.com/blackbirdworks/gopherstack/services/signin"
	snsbackend "github.com/blackbirdworks/gopherstack/services/sns"
	sqsbackend "github.com/blackbirdworks/gopherstack/services/sqs"
	ssmbackend "github.com/blackbirdworks/gopherstack/services/ssm"
	ssobackend "github.com/blackbirdworks/gopherstack/services/sso"
	ssoadminbackend "github.com/blackbirdworks/gopherstack/services/ssoadmin"
	ssooidcbackend "github.com/blackbirdworks/gopherstack/services/ssooidc"
	sfnbackend "github.com/blackbirdworks/gopherstack/services/stepfunctions"
	stsbackend "github.com/blackbirdworks/gopherstack/services/sts"
	supportbackend "github.com/blackbirdworks/gopherstack/services/support"
	swfbackend "github.com/blackbirdworks/gopherstack/services/swf"
	textractbackend "github.com/blackbirdworks/gopherstack/services/textract"
	timestreaminfluxdbbackend "github.com/blackbirdworks/gopherstack/services/timestreaminfluxdb"
	timestreamquerybackend "github.com/blackbirdworks/gopherstack/services/timestreamquery"
	timestreamwritebackend "github.com/blackbirdworks/gopherstack/services/timestreamwrite"
	transcribebackend "github.com/blackbirdworks/gopherstack/services/transcribe"
	transferbackend "github.com/blackbirdworks/gopherstack/services/transfer"
	translatebackend "github.com/blackbirdworks/gopherstack/services/translate"
	verifiedpermissionsbackend "github.com/blackbirdworks/gopherstack/services/verifiedpermissions"
	vpclatticebackend "github.com/blackbirdworks/gopherstack/services/vpclattice"
	wafbackend "github.com/blackbirdworks/gopherstack/services/waf"
	wafv2backend "github.com/blackbirdworks/gopherstack/services/wafv2"
	workmailbackend "github.com/blackbirdworks/gopherstack/services/workmail"
	workspacesbackend "github.com/blackbirdworks/gopherstack/services/workspaces"
	xraybackend "github.com/blackbirdworks/gopherstack/services/xray"
)

// getServiceProviders returns the list of all available service providers.
func getServiceProviders() []service.Provider {
	return slices.Concat(getCoreServiceProviders(), getRemainingServiceProviders(), []service.Provider{
		&resourceexplorer2backend.Provider{},
		&servicecatalogbackend.Provider{},
		&ampbackend.Provider{},
		&timestreaminfluxdbbackend.Provider{},
		&bedrockagentcorecontrolbackend.Provider{},
		&agentcorebackend.Provider{},
		&s3vectorsbackend.Provider{},
		&cloudhsmv2backend.Provider{},
		&rumbackend.Provider{},
		&appintegrationsbackend.Provider{},
		&connectbackend.Provider{},
	})
}

// getCoreServiceProviders returns the foundational service providers.
// Extracted from getServiceProviders to satisfy the funlen limit and to
// give the inline registration list headroom as new services are added.
func getCoreServiceProviders() []service.Provider {
	return []service.Provider{
		&ddbbackend.Provider{},
		&s3backend.Provider{},
		&ssmbackend.Provider{},
		&iambackend.Provider{},
		&stsbackend.Provider{},
		&snsbackend.Provider{},
		&sqsbackend.Provider{},
		&kmsbackend.Provider{},
		&secretsmanagerbackend.Provider{},
		&lambdabackend.Provider{},
		&ebbackend.Provider{},
	}
}

// getRemainingServiceProviders returns the remaining service providers. New
// services should be registered in getMostRecentServiceProviders (the tail of
// the chain), not here, to keep this function under the funlen limit.
func getRemainingServiceProviders() []service.Provider {
	return append([]service.Provider{
		&apigwbackend.Provider{},
		&cwlogsbackend.Provider{},
		&sfnbackend.Provider{},
		&cwbackend.Provider{},
		&kinesisbackend.Provider{},
		&elasticachebackend.Provider{},
		&route53backend.Provider{},
		&sesbackend.Provider{},
		&sesv2backend.Provider{},
		&ec2backend.Provider{},
		&opensearchbackend.Provider{},
		&acmbackend.Provider{},
		&acmpcabackend.Provider{},
		&redshiftbackend.Provider{},
		&redshiftbackend.ServerlessProvider{},
		&awsconfigbackend.Provider{},
		&s3controlbackend.Provider{},
		&s3filesbackend.Provider{},
		&resourcegroupsbackend.Provider{},
		&resourcegroupstaggingapibackend.Provider{},
		&swfbackend.Provider{},
		&firehosebackend.Provider{},
		&networkmonitorbackend.Provider{},
		&schedulerbackend.Provider{},
		&route53resolverbackend.Provider{},
		&rdsbackend.Provider{},
		&transcribebackend.Provider{},
		&pollybackend.Provider{},
		&supportbackend.Provider{},
		&ecrbackend.Provider{},
		&ecsbackend.Provider{},
		&fisbackend.Provider{},
		&identitystorebackend.Provider{},
		&organizationsbackend.Provider{},
		&cognitoidpbackend.Provider{},
		&cognitoidentitybackend.Provider{},
		&iotbackend.Provider{},
		&iotdataplanebackend.Provider{},
		&appsyncbackend.Provider{},
		&apigwmgmtbackend.Provider{},
		&appconfigdatabackend.Provider{},
		&amplifybackend.Provider{},
		&autoscalingbackend.Provider{},
		&apigwv2backend.Provider{},
		&athenabackend.Provider{},
		&appconfigbackend.Provider{},
		&backupbackend.Provider{},
		&cloudtrailbackend.Provider{},
		&applicationautoscalingbackend.Provider{},
		&batchbackend.Provider{},
		&bedrockbackend.Provider{},
		&bedrockruntimebackend.Provider{},
		&budgetsbackend.Provider{},
		&cebackend.Provider{},
		&pricingbackend.Provider{},
		&cloudcontrolbackend.Provider{},
		&cloudfrontbackend.Provider{},
		&cfkvsbackend.Provider{},
		&codeartifactbackend.Provider{},
		&codebuildbackend.Provider{},
		&codecommitbackend.Provider{},
		&codepipelinebackend.Provider{},
		&codeconnectionsbackend.Provider{},
		&codedeploybackend.Provider{},
		&dmsbackend.Provider{},
		&codestarconnectionsbackend.Provider{},
		&dynamodbstreamsbackend.Provider{},
		&elasticbeanstalkbackend.Provider{},
		&elasticsearchbackend.Provider{},
		&efsbackend.Provider{},
		&eksbackend.Provider{},
		&elbbackend.Provider{},
		&elbv2backend.Provider{},
		&emrserverlessbackend.Provider{},
		&emrbackend.Provider{},
		&gluebackend.Provider{},
		&guarddutybackend.Provider{},
		&inspector2backend.Provider{},
		&docdbbackend.Provider{},
		&dsqlbackend.Provider{},
		&globalacceleratorbackend.Provider{},
		&curbackend.Provider{},
		&bcmdataexportsbackend.Provider{},
		&glacierbackend.Provider{},
		&iotanalyticsbackend.Provider{},
		&iotwirelessbackend.Provider{},
		&kinesisanalyticsbackend.Provider{},
		&kafkabackend.Provider{},
		&kafkaconnectbackend.Provider{},
		&kinesisanalyticsv2backend.Provider{},
		&kinesisvideobackend.Provider{},
		&networkfirewallbackend.Provider{},
		&ecrpublicbackend.Provider{},
		&lakeformationbackend.Provider{},
		&managedblockchainbackend.Provider{},
		&mediaconvertbackend.Provider{},
		&mqbackend.Provider{},
		&mediastorebackend.Provider{},
	}, getLatestServiceProviders()...)
}

// getLatestServiceProviders returns providers for additional services.
// Extracted from getServiceProviders to satisfy the funlen limit.
func getLatestServiceProviders() []service.Provider {
	return append([]service.Provider{
		&mediastoredatabackend.Provider{},
		&memorydbbackend.Provider{},
	}, getNewestServiceProviders()...)
}

// getNewestServiceProviders returns the most recently added service providers.
// Extracted from getServiceProviders to satisfy the funlen limit.
func getNewestServiceProviders() []service.Provider {
	return append([]service.Provider{
		&lambdawebbackend.Provider{},
		&mwaabackend.Provider{},
		&neptunebackend.Provider{},
		&signinbackend.Provider{},
	}, getMostRecentServiceProviders()...)
}

// getLeadingRecentServiceProviders returns the first part of the most recent providers, up to and including Azure ARM.
func getLeadingRecentServiceProviders() []service.Provider {
	return []service.Provider{
		&azureblobbackend.Provider{},
		&azurequeuebackend.Provider{},
		&azurefilebackend.Provider{},
		&azuremonitorbackend.Provider{},
		&azuregraphbackend.Provider{},
		&azuretablebackend.Provider{},
		&azureservicebusbackend.Provider{},
		&azureeventhubsbackend.Provider{},
		&azureeventgridbackend.Provider{},
		&azureappconfigbackend.Provider{},
		&azureacrbackend.Provider{},
		&azurefunctionsbackend.Provider{},
		&azureredisbackend.Provider{},
		&azuresqlbackend.Provider{},
		&azurestoragevhostbackend.Provider{},
		&azurekeyvaultbackend.Provider{},
		&cosmosdbbackend.Provider{},
		&gcpstoragebackend.Provider{},
		&ociobjectstoragebackend.Provider{},
		&ocivaultbackend.Provider{},
		&ocistreamingbackend.Provider{},
		&ociidentitybackend.Provider{},
		&ocifunctionsbackend.Provider{},
		&ocilogging.Provider{},
		&ocimonitoring.Provider{},
		&ocicorebackend.Provider{},
		&ociqueuebackend.Provider{},
		&ocinotificationsbackend.Provider{},
		&ocioke.Provider{},
		&ocimysqlbackend.Provider{},
		&ocinosql.Provider{},
		&ociapigateway.Provider{},
		&ocievents.Provider{},
		&ociloadbalancer.Provider{},
		&ociartifacts.Provider{},
		&ocicontainerinstances.Provider{},
		&ocidns.Provider{},
		&ocidatabase.Provider{},
		&ocifilestorage.Provider{},
		&gcppubsubbackend.Provider{},
		&gcpsecretmanagerbackend.Provider{},
		&gcpkmsbackend.Provider{},
		&gcpcloudtasksbackend.Provider{},
		&gcpschedulerbackend.Provider{},
		&gcprunbackend.Provider{},
		&gcpfunctionsbackend.Provider{},
		&gcpbigquerybackend.Provider{},
		&gcpsqlbackend.Provider{},
		&gcpspannerbackend.Provider{},
		&gcpbigtablebackend.Provider{},
		&gcpeventarcbackend.Provider{},
		&gcpworkflowsbackend.Provider{},
		&gcpdatastorebackend.Provider{},
		&gcpdnsbackend.Provider{},
		&gcpcomputebackend.Provider{},
		&gcpcontainerbackend.Provider{},
		&gcpidtkbackend.Provider{},
		&gcpapigatewaybackend.Provider{},
		&gcpbatchbackend.Provider{},
		&gcprmbackend.Provider{},
		&gcploggingbackend.Provider{},
		&gcpmonitoringbackend.Provider{},
		&gcpredisbackend.Provider{},
		&gcparbackend.Provider{},
		&gcpcloudbuildbackend.Provider{},
		&gcpiambackend.Provider{},
		&gcpfirestorebackend.Provider{},
		&azurearmbackend.Provider{},
	}
}

func getMostRecentServiceProviders() []service.Provider {
	return append(getLeadingRecentServiceProviders(), []service.Provider{
		&pinpointbackend.Provider{},
		&pipesbackend.Provider{},
		&codegurureviewerbackend.Provider{},
		&marketplacemeteringbackend.Provider{},
		&marketplaceentitlementservicebackend.Provider{},
		&accessanalyzerbackend.Provider{},
		&accountbackend.Provider{},
		&rambackend.Provider{},
		&rolesanywherebackend.Provider{},
		&rdsdatabackend.Provider{},
		&redshiftdatabackend.Provider{},
		&sagemakerbackend.Provider{},
		&sagemakerruntimebackend.Provider{},
		&servicediscoverybackend.Provider{},
		&serverlessrepobackend.Provider{},
		&shieldbackend.Provider{},
		&ssoadminbackend.Provider{},
		&ssooidcbackend.Provider{},
		&ssobackend.Provider{},
		&textractbackend.Provider{},
		&comprehendbackend.Provider{},
		&timestreamwritebackend.Provider{},
		&timestreamquerybackend.Provider{},
		&transferbackend.Provider{},
		&verifiedpermissionsbackend.Provider{},
		&wafbackend.Provider{},
		&wafv2backend.Provider{},
		&workmailbackend.Provider{},
		&workspacesbackend.Provider{},
		&xraybackend.Provider{},
		&s3tablesbackend.Provider{},
		&databrewbackend.Provider{},
		&cleanroomsbackend.Provider{},
		&directoryservicebackend.Provider{},
		&forecastbackend.Provider{},
		&mediatailorbackend.Provider{},
		&macie2backend.Provider{},
		&apprunnerbackend.Provider{},
		&appmeshbackend.Provider{},
		&appstreambackend.Provider{},
		&detectivebackend.Provider{},
		&datasyncbackend.Provider{},
		&opsworksbackend.Provider{},
		&dlmbackend.Provider{},
		&fsxbackend.Provider{},
		&daxbackend.Provider{},
		&medialivebackend.Provider{},
		&mediapackagebackend.Provider{},
		&personalizebackend.Provider{},
		&quicksightbackend.Provider{},
		&rekognitionbackend.Provider{},
		&translatebackend.Provider{},
		&securityhubbackend.Provider{},
		&vpclatticebackend.Provider{},
		&omicsbackend.Provider{},
		&bedrockagentbackend.Provider{},
		&grafanabackend.Provider{},
		&outpostsbackend.Provider{},
		&resiliencehubbackend.Provider{},
		&route53recoverycontrolconfigbackend.Provider{},
		&route53recoveryclusterbackend.Provider{},
		&route53recoveryreadinessbackend.Provider{},
		&arczonalshiftbackend.Provider{},
		&directconnectbackend.Provider{},
		&mgnbackend.Provider{},
		&networkmanagerbackend.Provider{},
		&lightsailbackend.Provider{},
		&oambackend.Provider{},
		&servicequotasbackend.Provider{},
		&azuresearchbackend.Provider{},
	}...)
}
