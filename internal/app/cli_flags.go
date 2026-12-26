package app

import (
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	stssdk "github.com/aws/aws-sdk-go-v2/service/sts"

	"github.com/blackbirdworks/gopherstack/demo"
	"github.com/blackbirdworks/gopherstack/internal/awswire/iam"
	"github.com/blackbirdworks/gopherstack/internal/awswire/kms"
	"github.com/blackbirdworks/gopherstack/internal/awswire/secretsmanager"
	"github.com/blackbirdworks/gopherstack/internal/awswire/sns"
	sqssdk "github.com/blackbirdworks/gopherstack/internal/awswire/sqs"
	ssmsdk "github.com/blackbirdworks/gopherstack/internal/awswire/ssm"
	"github.com/blackbirdworks/gopherstack/internal/cliconfig"
	"github.com/blackbirdworks/gopherstack/pkgs/chaos"
	"github.com/blackbirdworks/gopherstack/pkgs/config"
	"github.com/blackbirdworks/gopherstack/pkgs/endpointstrategy"
	"github.com/blackbirdworks/gopherstack/pkgs/extensions"
	"github.com/blackbirdworks/gopherstack/pkgs/gcpenforce"
	"github.com/blackbirdworks/gopherstack/pkgs/iampolicystream"
	"github.com/blackbirdworks/gopherstack/pkgs/portalloc"
	"github.com/blackbirdworks/gopherstack/pkgs/registryauth"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	ampbackend "github.com/blackbirdworks/gopherstack/services/amp"
	athenabackend "github.com/blackbirdworks/gopherstack/services/athena"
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
	agentcorebackend "github.com/blackbirdworks/gopherstack/services/bedrockagentcore"
	cwlogsbackend "github.com/blackbirdworks/gopherstack/services/cloudwatchlogs"
	codebuildbackend "github.com/blackbirdworks/gopherstack/services/codebuild"
	cosmosdbbackend "github.com/blackbirdworks/gopherstack/services/cosmosdb"
	daxbackend "github.com/blackbirdworks/gopherstack/services/dax"
	dsqlbackend "github.com/blackbirdworks/gopherstack/services/dsql"
	ddbbackend "github.com/blackbirdworks/gopherstack/services/dynamodb"
	ec2backend "github.com/blackbirdworks/gopherstack/services/ec2"
	emrbackend "github.com/blackbirdworks/gopherstack/services/emr"
	ebbackend "github.com/blackbirdworks/gopherstack/services/eventbridge"
	fisbackend "github.com/blackbirdworks/gopherstack/services/fis"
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
	gluebackend "github.com/blackbirdworks/gopherstack/services/glue"
	iotbackend "github.com/blackbirdworks/gopherstack/services/iot"
	kinesisbackend "github.com/blackbirdworks/gopherstack/services/kinesis"
	kmsbackend "github.com/blackbirdworks/gopherstack/services/kms"
	lambdabackend "github.com/blackbirdworks/gopherstack/services/lambda"
	lambdawebbackend "github.com/blackbirdworks/gopherstack/services/lambdaweb"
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
	s3backend "github.com/blackbirdworks/gopherstack/services/s3"
	sesbackend "github.com/blackbirdworks/gopherstack/services/ses"
	sqsbackend "github.com/blackbirdworks/gopherstack/services/sqs"
	ssmbackend "github.com/blackbirdworks/gopherstack/services/ssm"
	sfnbackend "github.com/blackbirdworks/gopherstack/services/stepfunctions"
	stsbackend "github.com/blackbirdworks/gopherstack/services/sts"
	transcribebackend "github.com/blackbirdworks/gopherstack/services/transcribe"
	verifiedpermissionsbackend "github.com/blackbirdworks/gopherstack/services/verifiedpermissions"
	xraybackend "github.com/blackbirdworks/gopherstack/services/xray"
)

// CLI holds all command-line / environment-variable configuration for Gopherstack.
type CLI struct {
	SecretsManager                struct{} `embed:"" prefix:"secretsmanager-"`
	SNS                           struct{} `embed:"" prefix:"sns-"`
	IAM                           struct{} `embed:"" prefix:"iam-"`
	shutdownDeadline              time.Time
	mediaconvertHandler           service.Registerable
	cloudFrontHandler             service.Registerable
	kafkaconnectHandler           service.Registerable
	rumHandler                    service.Registerable
	oamHandler                    service.Registerable
	appintegrationsHandler        service.Registerable
	codegurureviewerHandler       service.Registerable
	connectHandler                service.Registerable
	cloudhsmv2Handler             service.Registerable
	emrserverlessHandler          service.Registerable
	s3tablesHandler               service.Registerable
	grafanaHandler                service.Registerable
	outpostsHandler               service.Registerable
	resiliencehubHandler          service.Registerable
	directconnectHandler          service.Registerable
	mgnHandler                    service.Registerable
	networkmanagerHandler         service.Registerable
	lightsailHandler              service.Registerable
	directoryServiceHandler       service.Registerable
	xrayHandler                   service.Registerable
	wafHandler                    service.Registerable
	wafv2Handler                  service.Registerable
	verifiedPermissionsHandler    service.Registerable
	transferHandler               service.Registerable
	timestreamqueryHandler        service.Registerable
	timestreamwriteHandler        service.Registerable
	textractHandler               service.Registerable
	ssoadminHandler               service.Registerable
	shieldHandler                 service.Registerable
	serverlessrepoHandler         service.Registerable
	elasticacheHandler            service.Registerable
	iotHandler                    service.Registerable
	ddbHandler                    service.Registerable
	s3Handler                     service.Registerable
	ssmHandler                    service.Registerable
	iamHandler                    service.Registerable
	stsHandler                    service.Registerable
	snsHandler                    service.Registerable
	sqsHandler                    service.Registerable
	lambdaHandler                 service.Registerable
	eventBridgeHandler            service.Registerable
	apiGatewayHandler             service.Registerable
	cognitoIDPHandler             service.Registerable
	stepFunctionsHandler          service.Registerable
	cloudWatchHandler             service.Registerable
	cloudFormationHandler         service.Registerable
	kmsHandler                    service.Registerable
	route53Handler                service.Registerable
	sesHandler                    service.Registerable
	sesv2Handler                  service.Registerable
	ec2Handler                    service.Registerable
	elasticsearchHandler          service.Registerable
	openSearchHandler             service.Registerable
	acmHandler                    service.Registerable
	acmpcaHandler                 service.Registerable
	redshiftHandler               service.Registerable
	redshiftServerlessHandler     service.Registerable
	rdsHandler                    service.Registerable
	awsconfigHandler              service.Registerable
	sagemakerRuntimeHandler       service.Registerable
	resourcegroupsHandler         service.Registerable
	resourcegroupstaggingHandler  service.Registerable
	swfHandler                    service.Registerable
	firehoseHandler               service.Registerable
	networkmonitorHandler         service.Registerable
	arcZonalShiftHandler          service.Registerable
	route53RecoveryClusterHandler service.Registerable
	route53RecoveryControlHandler service.Registerable
	route53RecoveryReadyHandler   service.Registerable
	schedulerHandler              service.Registerable
	servicediscoveryHandler       service.Registerable
	transcribeHandler             service.Registerable
	supportHandler                service.Registerable
	appSyncHandler                service.Registerable
	iotDataPlaneHandler           service.Registerable
	apiGatewayMgmtHandler         service.Registerable
	appConfigDataHandler          service.Registerable
	amplifyHandler                service.Registerable
	inspector2Handler             service.Registerable
	apiGatewayV2Handler           service.Registerable
	secretsManagerHandler         service.Registerable
	backupHandler                 service.Registerable
	cloudtrailHandler             service.Registerable
	azureARMHandler               service.Registerable
	azureBlobHandler              service.Registerable
	azureGraphHandler             service.Registerable
	gcpStorageHandler             service.Registerable
	gcpPubSubHandler              service.Registerable
	gcpFirestoreHandler           service.Registerable
	gcpSecretManagerHandler       service.Registerable
	gcpCloudTasksHandler          service.Registerable
	gcpSchedulerHandler           service.Registerable
	gcpBigtableHandler            service.Registerable
	gcpEventarcHandler            service.Registerable
	gcpSpannerHandler             service.Registerable
	gcpArtifactRegistryHandler    service.Registerable
	gcpRunHandler                 service.Registerable
	gcpFunctionsHandler           service.Registerable
	gcpBigQueryHandler            service.Registerable
	gcpIAMHandler                 service.Registerable
	gcpKMSHandler                 service.Registerable
	azureQueueHandler             service.Registerable
	azureTableHandler             service.Registerable
	azureServiceBusHandler        service.Registerable
	azureKeyVaultHandler          service.Registerable
	azureEventHubsHandler         service.Registerable
	azureEventGridHandler         service.Registerable
	azureAppConfigHandler         service.Registerable
	azureSearchHandler            service.Registerable
	azureRedisHandler             service.Registerable
	azureSQLHandler               service.Registerable
	azureACRHandler               service.Registerable
	lambdaWebHandler              service.Registerable
	azureFunctionsHandler         service.Registerable
	azureFileHandler              service.Registerable
	gcpWorkflowsHandler           service.Registerable
	gcpDNSHandler                 service.Registerable
	gcpDatastoreHandler           service.Registerable
	gcpComputeHandler             service.Registerable
	ociObjectStorageHandler       service.Registerable
	ociFunctionsHandler           service.Registerable
	ociCoreHandler                service.Registerable
	gcpContainerHandler           service.Registerable
	gcpIdentityToolkitHandler     service.Registerable
	gcpAPIGatewayHandler          service.Registerable
	gcpBatchHandler               service.Registerable
	gcpResourceManagerHandler     service.Registerable
	ociQueueHandler               service.Registerable
	ociNotificationsHandler       service.Registerable
	ociContainerEngineHandler     service.Registerable
	ociMySQLHandler               service.Registerable
	ociLoggingHandler             service.Registerable
	ociMonitoringHandler          service.Registerable
	ociNoSQLHandler               service.Registerable
	ociAPIGatewayHandler          service.Registerable
	ociEventsHandler              service.Registerable
	ociLoadBalancerHandler        service.Registerable
	ociArtifactsHandler           service.Registerable
	ociContainerInstancesHandler  service.Registerable
	ociDNSHandler                 service.Registerable
	ociDatabaseHandler            service.Registerable
	ociFileStorageHandler         service.Registerable
	azureMonitorHandler           service.Registerable
	ociVaultHandler               service.Registerable
	ociStreamingHandler           service.Registerable
	ociIdentityHandler            service.Registerable
	gcpCloudBuildHandler          service.Registerable
	gcpRedisHandler               service.Registerable
	gcpMonitoringHandler          service.Registerable
	gcpSQLHandler                 service.Registerable
	gcpLoggingHandler             service.Registerable
	cosmosDBHandler               service.Registerable
	mediastoreHandler             service.Registerable
	applicationautoscalingHandler service.Registerable
	batchHandler                  service.Registerable
	bedrockHandler                service.Registerable
	bedrockruntimeHandler         service.Registerable
	ceHandler                     service.Registerable
	cloudcontrolHandler           service.Registerable
	mediastoredataHandler         service.Registerable
	codeArtifactHandler           service.Registerable
	codebuildHandler              service.Registerable
	codeCommitHandler             service.Registerable
	codePipelineHandler           service.Registerable
	codeConnectionsHandler        service.Registerable
	codeDeployHandler             service.Registerable
	comprehendHandler             service.Registerable
	dmsHandler                    service.Registerable
	codeStarConnectionsHandler    service.Registerable
	dynamodbStreamsHandler        service.Registerable
	docdbHandler                  service.Registerable
	dsqlHandler                   service.Registerable
	elasticbeanstalkHandler       service.Registerable
	ecrHandler                    service.Registerable
	ecrPublicHandler              service.Registerable
	ecsHandler                    service.Registerable
	efsHandler                    service.Registerable
	eksHandler                    service.Registerable
	elbHandler                    service.Registerable
	elbv2Handler                  service.Registerable
	route53resolverHandler        service.Registerable
	cloudWatchLogsHandler         service.Registerable
	s3controlHandler              service.Registerable
	cognitoIdentityHandler        service.Registerable
	fisHandler                    service.Registerable
	identitystoreHandler          service.Registerable
	emrHandler                    service.Registerable
	glacierHandler                service.Registerable
	iotwirelessHandler            service.Registerable
	kinesisHandler                service.Registerable
	lakeformationHandler          service.Registerable
	glueHandler                   service.Registerable
	guarddutyHandler              service.Registerable
	sagemakerHandler              service.Registerable
	kinesisanalyticsHandler       service.Registerable
	autoscalingHandler            service.Registerable
	kafkaHandler                  service.Registerable
	kinesisanalyticsv2Handler     service.Registerable
	kinesisvideoHandler           service.Registerable
	managedblockchainHandler      service.Registerable
	memorydbHandler               service.Registerable
	mqHandler                     service.Registerable
	appConfigHandler              service.Registerable
	athenaHandler                 service.Registerable
	fsxHandler                    service.Registerable
	organizationsHandler          service.Registerable
	mwaaHandler                   service.Registerable
	neptuneHandler                service.Registerable
	pinpointHandler               service.Registerable
	pipesHandler                  service.Registerable
	rdsdataHandler                service.Registerable
	ramHandler                    service.Registerable
	redshiftdataHandler           service.Registerable
	iotanalyticsHandler           service.Registerable
	datasyncHandler               service.Registerable
	macie2Handler                 service.Registerable
	accessanalyzerHandler         service.Registerable
	s3Client                      *s3.Client
	snsClient                     *sns.Client
	demoCallers                   map[string]demo.Caller
	secretsManagerClient          *secretsmanager.Client
	sqsClient                     *sqssdk.Client
	stsClient                     *stssdk.Client
	ddbClient                     *dynamodb.Client
	faultStore                    *chaos.FaultStore
	extHost                       *extensionHost
	globalConfig                  *config.GlobalConfig
	kmsClient                     *kms.Client
	ssmClient                     *ssmsdk.Client
	localstackInit                *localstackInitState
	iamStream                     *iampolicystream.Recorder
	iamClient                     *iam.Client
	portAlloc                     *portalloc.Allocator
	engineModes                   map[string]string
	Endpoints                     endpointstrategy.Flags              `embed:""`
	Transcribe                    transcribebackend.Settings          `embed:"" prefix:"transcribe-"`
	AzureRedis                    azureredisbackend.Settings          `embed:"" prefix:"azure-redis-"`
	AzureQueue                    azurequeuebackend.Settings          `embed:"" prefix:"azure-queue-"`
	AzureTable                    azuretablebackend.Settings          `embed:"" prefix:"azure-table-"`
	Glue                          gluebackend.Settings                `embed:"" prefix:"glue-"`
	DSQL                          dsqlbackend.Settings                `embed:"" prefix:"dsql-"`
	EngineSwitch                  EngineSettings                      `embed:""`
	ELBv2                         ELBv2Settings                       `embed:"" prefix:"elbv2-"`
	LambdaWeb                     lambdawebbackend.Settings           `embed:"" prefix:"lambdaweb-"`
	MWAAEngine                    string                              `                                       name:"mwaa-engine"             env:"MWAA_ENGINE"                         default:"stub"          help:"MWAA engine mode: stub (state only) or docker (real Apache Airflow container per environment)."`                                                                                                             //nolint:lll // config struct tags are intentionally verbose
	EC2DockerFlags                string                              `                                       name:"ec2-docker-flags"        env:"GOPHERSTACK_EC2_DOCKER_FLAGS"        default:""              help:"Extra docker-run options for EC2 docker containers (--privileged, -e, -v, --cap-add/--cap-drop, -m, --cpus, --network, -p); others are rejected at startup."`                                                //nolint:lll // config struct tags are intentionally verbose
	FlinkEngine                   string                              `                                       name:"flink-engine"            env:"FLINK_ENGINE"                        default:"stub"          help:"Managed Flink engine mode: stub (state only) or docker (real Flink cluster and job per running application)."`                                                                                               //nolint:lll // config struct tags are intentionally verbose
	DNSResolveIP                  string                              `                                       name:"dns-resolve-ip"          env:"DNS_RESOLVE_IP"                      default:"127.0.0.1"     help:"IP address synthetic hostnames resolve to."`                                                                                                                                                                 //nolint:lll // config struct tags are intentionally verbose
	MQEngine                      string                              `                                       name:"mq-engine"               env:"MQ_ENGINE"                           default:"stub"          help:"Amazon MQ engine mode: stub (metadata only) or docker (real RabbitMQ/ActiveMQ container per broker)."`                                                                                                       //nolint:lll // config struct tags are intentionally verbose
	EKSEngine                     string                              `                                       name:"eks-engine"              env:"EKS_ENGINE"                          default:"stub"          help:"EKS engine mode: stub (metadata only) or docker (real single-node k3s cluster per CreateCluster)."`                                                                                                          //nolint:lll // config struct tags are intentionally verbose
	GKEEngine                     string                              `                                       name:"gke-engine"              env:"GKE_ENGINE"                          default:"stub"          help:"GKE engine mode: stub (control plane only) or docker (real single-node k3s cluster per CreateCluster)."`                                                                                                     //nolint:lll // config struct tags are intentionally verbose
	RDSEngine                     string                              `                                       name:"rds-engine"              env:"RDS_ENGINE"                          default:"stub"          help:"RDS engine mode: stub (metadata only) or docker (real database container)."`                                                                                                                                 //nolint:lll // config struct tags are intentionally verbose
	DMSEngine                     string                              `                                       name:"dms-engine"              env:"DMS_ENGINE"                          default:"stub"          help:"DMS engine mode: stub (task state only) or docker (real full-load and CDC data movement)."`                                                                                                                  //nolint:lll // config struct tags are intentionally verbose
	SageMakerEngine               string                              `                                       name:"sagemaker-engine"        env:"SAGEMAKER_ENGINE"                    default:"stub"          help:"SageMaker engine mode: stub (control plane only; InvokeEndpoint is unavailable) or docker (endpoints and jobs run model, training, processing and transform containers)."`                                   //nolint:lll // config struct tags are intentionally verbose
	DocDBEngine                   string                              `                                       name:"docdb-engine"            env:"DOCDB_ENGINE"                        default:"stub"          help:"DocumentDB engine mode: stub (metadata only) or docker (real MongoDB container per cluster)."`                                                                                                               //nolint:lll // config struct tags are intentionally verbose
	RedshiftEngine                string                              `                                       name:"redshift-engine"         env:"REDSHIFT_ENGINE"                     default:"stub"          help:"Redshift engine mode: stub (metadata only) or docker (real Postgres container per cluster; Data API runs SQL against it)."`                                                                                  //nolint:lll // config struct tags are intentionally verbose
	NeptuneEngine                 string                              `                                       name:"neptune-engine"          env:"NEPTUNE_ENGINE"                      default:"stub"          help:"Neptune engine mode: stub (metadata only), embedded (in-process Gremlin, openCypher and Bolt on one graph) or docker (NEPTUNE_GREMLIN=container: a Gremlin Server container per cluster)."`                  //nolint:lll // config struct tags are intentionally verbose
	EC2Provider                   string                              `                                       name:"ec2-provider"            env:"EC2_PROVIDER"                        default:"inmemory"      help:"EC2 compute provider: inmemory (stub) or docker (launches real containers as instances)."`                                                                                                                   //nolint:lll // config struct tags are intentionally verbose
	EC2DockerImage                string                              `                                       name:"ec2-docker-image"        env:"EC2_DOCKER_IMAGE"                    default:"amazonlinux:2" help:"Docker image used by the EC2 docker provider when launching instances."`                                                                                                                                     //nolint:lll // config struct tags are intentionally verbose
	EC2DockerNetwork              string                              `                                       name:"ec2-docker-network"      env:"EC2_DOCKER_NETWORK"                  default:""              help:"Docker network EC2 docker-provider containers attach to (empty = daemon default bridge)."`                                                                                                                   //nolint:lll // config struct tags are intentionally verbose
	EC2DockerSSHHostIP            string                              `                                       name:"ec2-docker-ssh-host-ip"  env:"EC2_DOCKER_SSH_HOST_IP"              default:"127.0.0.1"     help:"Host IP that mapped EC2-docker SSH ports bind to (use 0.0.0.0 to expose externally)."`                                                                                                                       //nolint:lll // config struct tags are intentionally verbose
	KafkaEngine                   string                              `                                       name:"kafka-engine"            env:"KAFKA_ENGINE"                        default:"stub"          help:"MSK engine mode: stub (metadata only) or docker (real Kafka broker per cluster)."`                                                                                                                           //nolint:lll // config struct tags are intentionally verbose
	TransferSFTPHost              string                              `                                       name:"transfer-sftp-host"      env:"TRANSFER_SFTP_HOST"                  default:"127.0.0.1"     help:"Host the Transfer Family SFTP listener binds to."`                                                                                                                                                           //nolint:lll // config struct tags are intentionally verbose
	Port                          string                              `                                       name:"port"                    env:"PORT"                                default:"8000"          help:"HTTP server port."`                                                                                                                                                                                          //nolint:lll // config struct tags are intentionally verbose
	DataDir                       string                              `                                       name:"data-dir"                env:"GOPHERSTACK_DATA_DIR"                default:""              help:"Directory for persistence data files (default: ~/.gopherstack/data, or /data in containers)."`                                                                                                               //nolint:lll // config struct tags are intentionally verbose
	DNSListenAddr                 string                              `                                       name:"dns-addr"                env:"DNS_ADDR"                            default:""              help:"Address for embedded DNS server (e.g. :10053). Empty = disabled."`                                                                                                                                           //nolint:lll // config struct tags are intentionally verbose
	LogLevel                      string                              `                                       name:"log-level"               env:"LOG_LEVEL"                           default:"info"          help:"Log level (debug|info|warn|error)."`                                                                                                                                                                         //nolint:lll // config struct tags are intentionally verbose
	SigV4Secret                   string                              `                                       name:"sigv4-secret"            env:"SIGV4_SECRET"                        default:"test"          help:"Secret access key SigV4 validation signs against (used only when --validate-sigv4 is set)."`                                                                                                                 //nolint:lll // config struct tags are intentionally verbose
	OpenSearchEngine              string                              `                                       name:"opensearch-engine"       env:"OPENSEARCH_ENGINE"                   default:"stub"          help:"OpenSearch engine mode: stub (API-only) or docker."`                                                                                                                                                         //nolint:lll // config struct tags are intentionally verbose
	ElasticsearchEngine           string                              `                                       name:"elasticsearch-engine"    env:"ELASTICSEARCH_ENGINE"                default:"stub"          help:"Elasticsearch engine mode: stub (API-only) or docker."`                                                                                                                                                      //nolint:lll // config struct tags are intentionally verbose
	MemoryDBEngine                string                              `                                       name:"memorydb-engine"         env:"MEMORYDB_ENGINE"                     default:"embedded"      help:"MemoryDB engine mode: embedded (miniredis), stub, or docker."`                                                                                                                                               //nolint:lll // config struct tags are intentionally verbose
	AccountID                     string                              `                                       name:"account-id"              env:"ACCOUNT_ID"                          default:"000000000000"  help:"Mock AWS account ID used in ARNs."`                                                                                                                                                                          //nolint:lll // config struct tags are intentionally verbose
	TLSCertFile                   string                              `                                       name:"tls-cert"                env:"TLS_CERT"                            default:""              help:"Path to a TLS certificate (PEM). Enables an HTTPS listener; requires --tls-key. Empty = HTTP only."`                                                                                                         //nolint:lll // config struct tags are intentionally verbose
	TLSKeyFile                    string                              `                                       name:"tls-key"                 env:"TLS_KEY"                             default:""              help:"Path to a TLS private key (PEM). Required with --tls-cert."`                                                                                                                                                 //nolint:lll // config struct tags are intentionally verbose
	Compression                   string                              `                                       name:"compression"             env:"COMPRESSION"                         default:"on"            help:"Runtime response compression: zstd/br/gzip for the dashboard, gzip for DynamoDB clients that opt in."                                                                                         enum:"on,off"` //nolint:lll // config struct tags are intentionally verbose
	ElastiCacheEngine             string                              `                                       name:"elasticache-engine"      env:"ELASTICACHE_ENGINE"                  default:"embedded"      help:"ElastiCache engine mode: embedded (miniredis), stub, or docker."`                                                                                                                                            //nolint:lll // config struct tags are intentionally verbose
	Region                        string                              `                                       name:"region"                  env:"REGION"                              default:"us-east-1"     help:"AWS region (also read from AWS_DEFAULT_REGION and AWS_REGION)."`                                                                                                                                             //nolint:lll // config struct tags are intentionally verbose
	Pods                          PodsConfig                          `embed:"" prefix:"pod-"`
	ServiceFilter                 ServiceFilterSettings               `embed:""`
	DockerRegistry                registryauth.Settings               `embed:""`
	Extensions                    extensions.Settings                 `embed:""`
	GCPBatch                      gcpbatchbackend.Settings            `embed:"" prefix:"gcp-batch-"`
	AzureSQL                      azuresqlbackend.Settings            `embed:"" prefix:"azure-sql-"`
	S3InitBuckets                 []string                            `                                       name:"s3-bucket"               env:"S3_BUCKETS"                                                  help:"S3 bucket names to create on startup (may be specified multiple times or as a comma-separated list)."` //nolint:lll // config struct tags are intentionally verbose
	InitScripts                   []string                            `                                       name:"init-script"             env:"INIT_SCRIPTS"                                                help:"Shell scripts to run on startup (may be specified multiple times)."`                                   //nolint:lll // config struct tags are intentionally verbose
	GCPCloudTasks                 gcpcloudtasksbackend.Settings       `embed:"" prefix:"gcp-cloudtasks-"`
	GCPScheduler                  gcpschedulerbackend.Settings        `embed:"" prefix:"gcp-scheduler-"`
	GCPCloudBuild                 gcpcloudbuildbackend.Settings       `embed:"" prefix:"gcp-cloudbuild-"`
	InitDirs                      []string                            `                                       name:"init-dir"                env:"INIT_DIR"                                                    help:"Extra init-hook root holding boot.d/start.d/ready.d/shutdown.d (repeatable; /etc/localstack/init and /etc/gopherstack/init are always checked)."` //nolint:lll // config struct tags are intentionally verbose
	VerifiedPermissions           verifiedpermissionsbackend.Settings `embed:"" prefix:"verifiedpermissions-"`
	MCP                           MCPConfig                           `embed:"" prefix:"mcp-"`
	Network                       NetworkSettings                     `embed:""`
	ExtraListen                   []string                            `                                       name:"extra-listen"            env:"GOPHERSTACK_EXTRA_LISTEN"                                    help:"Additional ports to serve the same endpoint on (comma-separated)."` //nolint:lll // config struct tags are intentionally verbose
	Transparent                   TransparentSettings                 `embed:"" prefix:"transparent-"`
	AzureGraph                    azuregraphbackend.Settings          `embed:"" prefix:"azure-graph-"`
	PersistModes                  PersistModeSettings                 `embed:""`
	CORS                          CORSSettings                        `embed:"" prefix:"cors-"`
	AgentCore                     agentcorebackend.Settings           `embed:"" prefix:"agentcore-"`
	AzureFunctions                azurefunctionsbackend.Settings      `embed:"" prefix:"azure-functions-"`
	AzureEventGrid                azureeventgridbackend.Settings      `embed:"" prefix:"azure-eventgrid-"`
	AzureMonitor                  azuremonitorbackend.Settings        `embed:"" prefix:"azure-monitor-"`
	GCPResourceManager            gcprmbackend.Settings               `embed:"" prefix:"gcp-resourcemanager-"`
	AzureKeyVault                 azurekeyvaultbackend.Settings       `embed:"" prefix:"azure-keyvault-"`
	GCPSpanner                    gcpspannerbackend.Settings          `embed:"" prefix:"gcp-spanner-"`
	AzureAppConfig                azureappconfigbackend.Settings      `embed:"" prefix:"azure-appconfig-"`
	AzureACR                      azureacrbackend.Settings            `embed:"" prefix:"azure-acr-"`
	OCIFileStorage                ocifilestorage.Settings             `embed:"" prefix:"oci-filestorage-"`
	CodeBuild                     codebuildbackend.Settings           `embed:"" prefix:"codebuild-"`
	GCPSQL                        gcpsqlbackend.Settings              `embed:"" prefix:"gcp-sql-"`
	OCIDatabase                   ocidatabase.Settings                `embed:"" prefix:"oci-database-"`
	OCIContainerEngine            ocioke.Settings                     `embed:"" prefix:"oci-oke-"`
	OCIContainerInstances         ocicontainerinstances.Settings      `embed:""`
	GCPIdentityToolkit            gcpidtkbackend.Settings             `embed:"" prefix:"gcp-identitytoolkit-"`
	AzureBlob                     azureblobbackend.Settings           `embed:"" prefix:"azure-blob-"`
	OCIObjectStorage              ociobjectstoragebackend.Settings    `embed:"" prefix:"oci-objectstorage-"`
	GCPRun                        gcprunbackend.Settings              `embed:"" prefix:"gcp-run-"`
	GCPFunctions                  gcpfunctionsbackend.Settings        `embed:"" prefix:"gcp-functions-"`
	GCPArtifactRegistry           gcparbackend.Settings               `embed:"" prefix:"gcp-artifacts-"`
	CosmosDB                      cosmosdbbackend.Settings            `embed:"" prefix:"cosmosdb-"`
	S3                            s3backend.Settings                  `embed:"" prefix:"s3-"`
	SES                           sesbackend.Settings                 `embed:"" prefix:"ses-"`
	DAX                           daxbackend.Settings                 `embed:"" prefix:"dax-"`
	DynamoDB                      ddbbackend.Settings                 `embed:"" prefix:"dynamodb-"`
	OCIMySQL                      ocimysqlbackend.Settings            `embed:"" prefix:"oci-mysql-"`
	AzureARM                      azurearmbackend.Settings            `embed:"" prefix:"azure-arm-"`
	Lambda                        lambdabackend.Settings              `embed:"" prefix:"lambda-"`
	Lifecycle                     cliconfig.LifecycleSettings         `embed:"" prefix:"lifecycle-"`
	OCIFunctions                  ocifunctionsbackend.Settings        `embed:"" prefix:"oci-functions-"`
	AzureEventHubs                azureeventhubsbackend.Settings      `embed:"" prefix:"azure-eventhubs-"`
	Batch                         batchbackend.Settings               `embed:"" prefix:"batch-"`
	StepFunctions                 sfnbackend.Settings                 `embed:"" prefix:"stepfunctions-"`
	AzureServiceBus               azureservicebusbackend.Settings     `embed:"" prefix:"azure-servicebus-"`
	Kinesis                       kinesisbackend.Settings             `embed:"" prefix:"kinesis-"`
	EC2                           ec2backend.Settings                 `embed:"" prefix:"ec2-"`
	OCIAPIGateway                 ociapigateway.Settings              `embed:"" prefix:"oci-apigateway-"`
	OCIDNS                        ocidns.Settings                     `embed:"" prefix:"oci-dns-"`
	SSM                           ssmbackend.Settings                 `embed:"" prefix:"ssm-"`
	CloudWatchLogs                cwlogsbackend.Settings              `embed:"" prefix:"cloudwatchlogs-"`
	IoT                           iotbackend.Settings                 `embed:"" prefix:"iot-"`
	Athena                        athenabackend.Settings              `embed:"" prefix:"athena-"`
	OCIArtifacts                  ociartifacts.Settings               `embed:"" prefix:"oci-artifacts-"`
	EMR                           emrbackend.Settings                 `embed:"" prefix:"emr-"`
	OCILoadBalancer               ociloadbalancer.Settings            `embed:"" prefix:"oci-loadbalancer-"`
	OCIEvents                     ocievents.Settings                  `embed:"" prefix:"oci-events-"`
	AzureFile                     azurefilebackend.Settings           `embed:"" prefix:"azure-file-"`
	FIS                           fisbackend.Settings                 `embed:"" prefix:"fis-"`
	GCPStorage                    gcpstoragebackend.Settings          `embed:"" prefix:"gcp-storage-"`
	OCINoSQL                      ocinosql.Settings                   `embed:"" prefix:"oci-nosql-"`
	OCIMonitoring                 ocimonitoring.Settings              `embed:"" prefix:"oci-monitoring-"`
	OCILogging                    ocilogging.Settings                 `embed:"" prefix:"oci-logging-"`
	OCINotifications              ocinotificationsbackend.Settings    `embed:"" prefix:"oci-notifications-"`
	OCIQueue                      ociqueuebackend.Settings            `embed:"" prefix:"oci-queue-"`
	AMP                           ampbackend.Settings                 `embed:"" prefix:"amp-"`
	OCICore                       ocicorebackend.Settings             `embed:"" prefix:"oci-core-"`
	XRay                          xraybackend.Settings                `embed:"" prefix:"xray-"`
	GCPAPIGateway                 gcpapigatewaybackend.Settings       `embed:"" prefix:"gcp-apigateway-"`
	OCIIdentity                   ociidentitybackend.Settings         `embed:"" prefix:"oci-identity-"`
	OCIStreaming                  ocistreamingbackend.Settings        `embed:"" prefix:"oci-streaming-"`
	OCIVault                      ocivaultbackend.Settings            `embed:"" prefix:"oci-vault-"`
	CloudFormation                CloudFormationSettings              `embed:"" prefix:"cloudformation-"`
	Backup                        backupbackend.Settings              `embed:"" prefix:"backup-"`
	GCPDNS                        gcpdnsbackend.Settings              `embed:"" prefix:"gcp-dns-"`
	GCPDatastore                  gcpdatastorebackend.Settings        `embed:"" prefix:"gcp-datastore-"`
	AzureSearch                   azuresearchbackend.Settings         `embed:"" prefix:"azure-search-"`
	GCPLogging                    gcploggingbackend.Settings          `embed:"" prefix:"gcp-logging-"`
	GCPCompute                    gcpcomputebackend.Settings          `embed:"" prefix:"gcp-compute-"`
	PortRangeStart                int                                 `                                       name:"port-range-start"        env:"PORT_RANGE_START"                    default:"10000"         help:"Start of the port range for resource endpoints."`                                                                                                                                              //nolint:lll // config struct tags are intentionally verbose
	PortRangeEnd                  int                                 `                                       name:"port-range-end"          env:"PORT_RANGE_END"                      default:"10100"         help:"End (exclusive) of the port range for resource endpoints."`                                                                                                                                    //nolint:lll // config struct tags are intentionally verbose
	EC2DockerSSHPortMin           int                                 `                                       name:"ec2-docker-ssh-port-min" env:"EC2_DOCKER_SSH_PORT_MIN"             default:"0"             help:"Lower bound of the host TCP port range used to map EC2-docker SSH (0 = let Docker pick)."`                                                                                                     //nolint:lll // config struct tags are intentionally verbose
	EC2DockerSSHPortMax           int                                 `                                       name:"ec2-docker-ssh-port-max" env:"EC2_DOCKER_SSH_PORT_MAX"             default:"0"             help:"Upper bound of the host TCP port range used to map EC2-docker SSH."`                                                                                                                           //nolint:lll // config struct tags are intentionally verbose
	ElasticsearchProcessingDelay  time.Duration                       `                                       name:"es-processing-delay"     env:"ELASTICSEARCH_PROCESSING_DELAY"      default:"0s"            help:"Elasticsearch domain Processing window; 0 settles instantly."`                                                                                                                                 //nolint:lll // config struct tags are intentionally verbose
	InitScriptTimeout             time.Duration                       `                                       name:"init-timeout"            env:"INIT_TIMEOUT"                        default:"30s"           help:"Per-script timeout for init hooks."`                                                                                                                                                           //nolint:lll // config struct tags are intentionally verbose
	JanitorTimeout                time.Duration                       `                                       name:"janitor-timeout"         env:"JANITOR_TIMEOUT"                     default:"30s"           help:"Per-task timeout for janitor operations (TTL sweeps, table cleaners, etc.). Zero disables per-task timeouts. Higher values prevent deadlocks; lower values keep the janitor loop responsive."` //nolint:lll // config struct tags are intentionally verbose
	LatencyMs                     int                                 `                                       name:"latency-ms"              env:"LATENCY_MS"                          default:"0"             help:"Inject random latency [0,N) ms per request (0 = disabled). Values near the 30 s write timeout may cause connection errors."`                                                                   //nolint:lll // config struct tags are intentionally verbose
	AutoPurgeTTL                  time.Duration                       `                                       name:"auto-purge-ttl"          env:"AUTO_PURGE_TTL"                                              help:"If set, automatically reset all services on a timer based on the TTL (e.g., 10m)."`                                                                                                            //nolint:lll // config struct tags are intentionally verbose
	GCPContainer                  gcpcontainerbackend.Settings        `embed:"" prefix:"gcp-container-"`
	KMS                           kmsbackend.Settings                 `embed:"" prefix:"kms-"`
	STS                           stsbackend.Settings                 `embed:"" prefix:"sts-"`
	GCPRedis                      gcpredisbackend.Settings            `embed:"" prefix:"gcp-redis-"`
	GCPPubSub                     gcppubsubbackend.Settings           `embed:"" prefix:"gcp-pubsub-"`
	GCPSecretManager              gcpsecretmanagerbackend.Settings    `embed:"" prefix:"gcp-secretmanager-"`
	GCPWorkflows                  gcpworkflowsbackend.Settings        `embed:"" prefix:"gcp-workflows-"`
	GCPKMS                        gcpkmsbackend.Settings              `embed:"" prefix:"gcp-kms-"`
	GCPFirestore                  gcpfirestorebackend.Settings        `embed:"" prefix:"gcp-firestore-"`
	AzureStorageVHost             azurestoragevhostbackend.Settings   `embed:"" prefix:"azure-storage-vhost-"`
	GCPIAM                        gcpiambackend.Settings              `embed:"" prefix:"gcp-iam-"`
	GCPBigQuery                   gcpbigquerybackend.Settings         `embed:"" prefix:"gcp-bigquery-"`
	GCPBigtable                   gcpbigtablebackend.Settings         `embed:"" prefix:"gcp-bigtable-"`
	GCPEventarc                   gcpeventarcbackend.Settings         `embed:"" prefix:"gcp-eventarc-"`
	GCPMonitoring                 gcpmonitoringbackend.Settings       `embed:"" prefix:"gcp-monitoring-"`
	SQS                           sqsbackend.Settings                 `embed:"" prefix:"sqs-"`
	Localstack                    LocalstackSettings                  `embed:"" prefix:"localstack-"`
	GCPEnforce                    gcpenforce.Settings                 `embed:"" prefix:"gcp-enforce-"`
	EnforceIAM                    bool                                `                                       name:"enforce-iam"             env:"GOPHERSTACK_ENFORCE_IAM,ENFORCE_IAM" default:"false"         help:"Enable IAM policy enforcement. When true, every AWS API request is evaluated against attached IAM policies."` //nolint:lll // config struct tags are intentionally verbose
	EventBridge                   ebbackend.Settings                  `embed:"" prefix:"eventbridge-"`
	ValidateSigV4                 bool                                `                                       name:"validate-sigv4"          env:"VALIDATE_SIGV4"                      default:"false"         help:"Cryptographically validate AWS SigV4 request signatures (opt-in). Signed requests whose signature does not match --sigv4-secret are rejected."` //nolint:lll // config struct tags are intentionally verbose
	TransferSFTP                  bool                                `                                       name:"transfer-sftp"           env:"TRANSFER_SFTP"                       default:"false"         help:"Serve a real SFTP listener per Transfer Family server."`                                                                                        //nolint:lll // config struct tags are intentionally verbose
	TLS                           bool                                `                                       name:"tls"                     env:"TLS"                                 default:"false"         help:"Serve over HTTPS. With --tls-cert/--tls-key uses those files; otherwise a self-signed certificate is generated on demand."`                     //nolint:lll // config struct tags are intentionally verbose
	Demo                          bool                                `                                       name:"demo"                    env:"DEMO"                                default:"false"         help:"Load demo data on startup."`                                                                                                                    //nolint:lll // config struct tags are intentionally verbose
	Persist                       bool                                `                                       name:"persist"                 env:"PERSIST"                             default:"false"         help:"Enable snapshot-based persistence across restarts."`                                                                                            //nolint:lll // config struct tags are intentionally verbose
	IAMEnforceSCPs                bool                                `                                       name:"iam-enforce-scps"        env:"GOPHERSTACK_IAM_ENFORCE_SCPS"        default:"true"          help:"With IAM enforcement on, also evaluate Organizations service control policies for member-account principals. Set false to skip SCPs."`          //nolint:lll // config struct tags are intentionally verbose
	IAMAudit                      bool                                `                                       name:"iam-audit"               env:"GOPHERSTACK_IAM_AUDIT,IAM_SOFT_MODE" default:"false"         help:"IAM audit (soft) mode: evaluate and record every request in the IAM Policy Stream but never deny."`                                             //nolint:lll // config struct tags are intentionally verbose
	CostResourceLevelData         bool                                `                                       name:"ce-resource-level"       env:"GOPHERSTACK_CE_RESOURCE_LEVEL"       default:"false"         help:"Keep resource ids and tags on metered Cost Explorer rows for 14 days (resource-level data). Default off."`                                      //nolint:lll // config struct tags are intentionally verbose
	EnforceServiceQuotas          bool                                `                                       name:"enforce-service-quotas"  env:"GOPHERSTACK_ENFORCE_SERVICE_QUOTAS"  default:"false"         help:"Make S3, EC2, IAM, EKS and DynamoDB reject creates beyond the Service Quotas applied limit. Default off."`                                      //nolint:lll // config struct tags are intentionally verbose
	EnforceSecurityGroups         bool                                `                                       name:"enforce-security-groups" env:"GOPHERSTACK_ENFORCE_SECURITY_GROUPS" default:"false"         help:"Enforce EC2 security-group ingress on container-backed endpoints (RDS, EC2, DocDB, MSK, caches, MQ, Neptune, ECS); ingress only. Default off."` //nolint:lll // config struct tags are intentionally verbose
	EC2DockerEBSVolumes           bool                                `                                       name:"ec2-docker-ebs-volumes"  env:"GOPHERSTACK_EC2_DOCKER_EBS_VOLUMES"  default:"false"         help:"Map EC2 EBS volumes to Docker named volumes mounted at /mnt/ebs/<device> in EC2 docker-provider containers."`                                   //nolint:lll // config struct tags are intentionally verbose
	LocalstackCompat              bool                                `                                       name:"localstack-compat"       env:"GOPHERSTACK_LOCALSTACK_COMPAT"       default:"false"         help:"LocalStack drop-in mode: also listen on 4566 (auto-enabled when LOCALSTACK_*, GATEWAY_LISTEN, LS_LOG or PERSISTENCE is set)."`                  //nolint:lll // config struct tags are intentionally verbose
}
