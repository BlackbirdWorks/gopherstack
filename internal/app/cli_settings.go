package app

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/blackbirdworks/gopherstack/dashboard"
	"github.com/blackbirdworks/gopherstack/internal/cliconfig"
	"github.com/blackbirdworks/gopherstack/pkgs/config"
	"github.com/blackbirdworks/gopherstack/pkgs/endpointstrategy"
	"github.com/blackbirdworks/gopherstack/pkgs/gcpenforce"
	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
	"github.com/blackbirdworks/gopherstack/pkgs/persistence"
	ampbackend "github.com/blackbirdworks/gopherstack/services/amp"
	athenabackend "github.com/blackbirdworks/gopherstack/services/athena"
	azureappconfigbackend "github.com/blackbirdworks/gopherstack/services/azureappconfig"
	azurearmbackend "github.com/blackbirdworks/gopherstack/services/azurearm"
	azureblobbackend "github.com/blackbirdworks/gopherstack/services/azureblob"
	azureeventgridbackend "github.com/blackbirdworks/gopherstack/services/azureeventgrid"
	azureeventhubsbackend "github.com/blackbirdworks/gopherstack/services/azureeventhubs"
	azurefilebackend "github.com/blackbirdworks/gopherstack/services/azurefile"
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
	ocioke "github.com/blackbirdworks/gopherstack/services/ocicontainerengine"
	ocicorebackend "github.com/blackbirdworks/gopherstack/services/ocicore"
	ocifunctionsbackend "github.com/blackbirdworks/gopherstack/services/ocifunctions"
	ociidentitybackend "github.com/blackbirdworks/gopherstack/services/ociidentity"
	ocimysqlbackend "github.com/blackbirdworks/gopherstack/services/ocimysql"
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

// GetGlobalConfig returns the centralised account ID and region (config.Provider).
func (c *CLI) GetGlobalConfig() *config.GlobalConfig {
	if c.globalConfig == nil {
		c.globalConfig = config.NewGlobalConfig(
			c.AccountID,
			c.Region,
			c.LatencyMs,
			c.JanitorTimeout,
			c.EnforceIAM,
			c.AutoPurgeTTL,
		)
	}

	return c.globalConfig
}

// resolvedDataDir returns the effective data directory for persistence.
func (c *CLI) resolvedDataDir() string {
	if c.DataDir != "" {
		return c.DataDir
	}

	if _, err := os.Stat("/.dockerenv"); err == nil {
		return "/data"
	}

	home, err := os.UserHomeDir()
	if err != nil {
		return filepath.Join(".", ".gopherstack", "data")
	}

	return filepath.Join(home, ".gopherstack", "data")
}

// createPersistenceStore creates a FileStore using the resolved data directory.
func (c *CLI) createPersistenceStore() (*persistence.FileStore, error) {
	return persistence.NewFileStore(c.resolvedDataDir())
}

func (c *CLI) GetDynamoDBSettings() ddbbackend.Settings {
	s := c.DynamoDB
	s.CreateDelay = c.Lifecycle.Effective(s.CreateDelay)

	return s
}

// GetS3Settings returns S3 settings (s3.ConfigProvider).
func (c *CLI) GetS3Settings() s3backend.Settings {
	return c.S3
}

// GetAzureBlobSettings returns Azure Blob settings (azureblob.ConfigProvider).
func (c *CLI) GetAzureBlobSettings() azureblobbackend.Settings {
	return c.AzureBlob
}

// GetAzureKeyVaultSettings returns Azure Key Vault settings (azurekeyvault.ConfigProvider).
func (c *CLI) GetAzureKeyVaultSettings() azurekeyvaultbackend.Settings {
	return c.AzureKeyVault
}

// GetAzureKeyVaultPort returns the Key Vault listener's configured port
// (azurearm.KeyVaultPortProvider) so ARM's advertised vaultUri cannot diverge.
func (c *CLI) GetAzureKeyVaultPort() int {
	return c.AzureKeyVault.Port
}

// GetAzureMonitorSettings returns Azure Monitor Logs settings (azuremonitor.ConfigProvider).
func (c *CLI) GetAzureMonitorSettings() azuremonitorbackend.Settings {
	return c.AzureMonitor
}

// GetAzureFileSettings returns Azure Files settings (azurefile.ConfigProvider).
func (c *CLI) GetAzureFileSettings() azurefilebackend.Settings {
	return c.AzureFile
}

// GetAzureQueueSettings returns Azure Queue settings (azurequeue.ConfigProvider).
func (c *CLI) GetAzureQueueSettings() azurequeuebackend.Settings {
	return c.AzureQueue
}

// GetGCPPubSubSettings returns Google Cloud Pub/Sub settings (gcppubsub.ConfigProvider).
func (c *CLI) GetGCPPubSubSettings() gcppubsubbackend.Settings {
	return c.GCPPubSub
}

// GetGCPKMSSettings returns Google Cloud KMS settings (gcpkms.ConfigProvider).
func (c *CLI) GetGCPKMSSettings() gcpkmsbackend.Settings { return c.GCPKMS }

// GetGCPCloudTasksSettings returns Google Cloud Tasks settings (gcpcloudtasks.ConfigProvider).
func (c *CLI) GetGCPCloudTasksSettings() gcpcloudtasksbackend.Settings { return c.GCPCloudTasks }

// GetGCPSchedulerSettings returns Google Cloud Scheduler settings (gcpscheduler.ConfigProvider).
func (c *CLI) GetGCPSchedulerSettings() gcpschedulerbackend.Settings { return c.GCPScheduler }

// GetGCPRunSettings returns Google Cloud Run settings (gcprun.ConfigProvider).
func (c *CLI) GetGCPRunSettings() gcprunbackend.Settings { return c.GCPRun }

// GetGCPFunctionsSettings returns Google Cloud Functions settings (gcpfunctions.ConfigProvider).
func (c *CLI) GetGCPFunctionsSettings() gcpfunctionsbackend.Settings { return c.GCPFunctions }

// GetGCPBigQuerySettings returns Google BigQuery settings (gcpbigquery.ConfigProvider).
func (c *CLI) GetGCPBigQuerySettings() gcpbigquerybackend.Settings { return c.GCPBigQuery }

// GetGCPLoggingSettings returns Google Cloud Logging settings (gcplogging.ConfigProvider).
func (c *CLI) GetGCPLoggingSettings() gcploggingbackend.Settings { return c.GCPLogging }

// GetGCPMonitoringSettings returns Google Cloud Monitoring settings (gcpmonitoring.ConfigProvider).
func (c *CLI) GetGCPMonitoringSettings() gcpmonitoringbackend.Settings { return c.GCPMonitoring }

// GetGCPRedisSettings returns Google Memorystore for Redis settings (gcpredis.ConfigProvider).
func (c *CLI) GetGCPRedisSettings() gcpredisbackend.Settings { return c.GCPRedis }

// GetGCPSpannerSettings returns Google Cloud Spanner settings (gcpspanner.ConfigProvider).
func (c *CLI) GetGCPSpannerSettings() gcpspannerbackend.Settings { return c.GCPSpanner }

// GetGCPBigtableSettings returns Google Cloud Bigtable settings (gcpbigtable.ConfigProvider).
func (c *CLI) GetGCPBigtableSettings() gcpbigtablebackend.Settings { return c.GCPBigtable }

// GetGCPEventarcSettings returns Google Cloud Eventarc settings (gcpeventarc.ConfigProvider).
func (c *CLI) GetGCPEventarcSettings() gcpeventarcbackend.Settings { return c.GCPEventarc }

// GetGCPWorkflowsSettings returns Google Cloud Workflows settings (gcpworkflows.ConfigProvider).
func (c *CLI) GetGCPWorkflowsSettings() gcpworkflowsbackend.Settings { return c.GCPWorkflows }

// GetGCPDatastoreSettings returns Google Cloud Datastore settings (gcpdatastore.ConfigProvider).
func (c *CLI) GetGCPDatastoreSettings() gcpdatastorebackend.Settings { return c.GCPDatastore }

// GetGCPDNSSettings returns Google Cloud DNS settings (gcpdns.ConfigProvider).
func (c *CLI) GetGCPDNSSettings() gcpdnsbackend.Settings { return c.GCPDNS }

// GetGCPComputeSettings returns Compute Engine settings (gcpcompute.ConfigProvider).
func (c *CLI) GetGCPComputeSettings() gcpcomputebackend.Settings { return c.GCPCompute }

// GetGCPIdentityToolkitSettings returns Identity Platform settings (gcpidentitytoolkit.ConfigProvider).
func (c *CLI) GetGCPIdentityToolkitSettings() gcpidtkbackend.Settings {
	return c.GCPIdentityToolkit
}

// GetGCPAPIGatewaySettings returns API Gateway settings (gcpapigateway.ConfigProvider).
func (c *CLI) GetGCPAPIGatewaySettings() gcpapigatewaybackend.Settings { return c.GCPAPIGateway }

// GetGCPBatchSettings returns Batch settings (gcpbatch.ConfigProvider).
func (c *CLI) GetGCPBatchSettings() gcpbatchbackend.Settings { return c.GCPBatch }

// GetGCPResourceManagerSettings returns Resource Manager and Service Usage settings (gcprm.ConfigProvider).
func (c *CLI) GetGCPResourceManagerSettings() gcprmbackend.Settings { return c.GCPResourceManager }

// GetGCPEnforceSettings returns the opt-in GCP project and API-enablement enforcement switches.
func (c *CLI) GetGCPEnforceSettings() gcpenforce.Settings { return c.GCPEnforce }

// GetGCPContainerSettings returns Kubernetes Engine settings (gcpcontainer.ConfigProvider).
func (c *CLI) GetGCPContainerSettings() gcpcontainerbackend.Settings { return c.GCPContainer }

// GetGCPContainerEngine returns the Kubernetes Engine engine mode (gcpcontainer.EngineConfigProvider).
func (c *CLI) GetGCPContainerEngine() string { return c.engineMode("gke-engine", c.GKEEngine) }

// GetGCPCloudBuildSettings returns Google Cloud Build settings (gcpcloudbuild.ConfigProvider).
func (c *CLI) GetGCPCloudBuildSettings() gcpcloudbuildbackend.Settings { return c.GCPCloudBuild }

// GetGCPSQLSettings returns Google Cloud SQL settings (gcpsql.ConfigProvider).
func (c *CLI) GetGCPSQLSettings() gcpsqlbackend.Settings { return c.GCPSQL }

// GetAgentCoreSettings returns AgentCore data-plane settings (bedrockagentcore.ConfigProvider).
func (c *CLI) GetAgentCoreSettings() agentcorebackend.Settings { return c.AgentCore }

// GetAgentCoreEndpointURL returns the gopherstack URL as seen from AgentCore containers.
func (c *CLI) GetAgentCoreEndpointURL() string { return c.GetFlinkEndpointURL() }

// GetGCPIAMSettings returns Google Cloud IAM admin settings (gcpiam.ConfigProvider).
func (c *CLI) GetGCPIAMSettings() gcpiambackend.Settings { return c.GCPIAM }

// GetGCPSecretManagerSettings returns Google Secret Manager settings (gcpsecretmanager.ConfigProvider).
func (c *CLI) GetGCPSecretManagerSettings() gcpsecretmanagerbackend.Settings {
	return c.GCPSecretManager
}

// GetGCPFirestoreSettings returns Google Cloud Firestore settings (gcpfirestore.ConfigProvider).
func (c *CLI) GetGCPFirestoreSettings() gcpfirestorebackend.Settings {
	return c.GCPFirestore
}

// GetGCPStorageSettings returns Google Cloud Storage settings (gcpstorage.ConfigProvider).
func (c *CLI) GetGCPStorageSettings() gcpstoragebackend.Settings {
	return c.GCPStorage
}

// GetOCIObjectStorageSettings returns OCI Object Storage settings (ociobjectstorage.ConfigProvider).
func (c *CLI) GetOCIObjectStorageSettings() ociobjectstoragebackend.Settings {
	return c.OCIObjectStorage
}

// GetOCIVaultSettings returns OCI Vault settings (ocivault.ConfigProvider).
func (c *CLI) GetOCIVaultSettings() ocivaultbackend.Settings {
	return c.OCIVault
}

// GetOCIIdentitySettings returns OCI Identity settings (ociidentity.ConfigProvider).
func (c *CLI) GetOCIIdentitySettings() ociidentitybackend.Settings {
	return c.OCIIdentity
}

// GetOCICoreSettings returns OCI Core Services settings (ocicore.ConfigProvider).
func (c *CLI) GetOCICoreSettings() ocicorebackend.Settings {
	return c.OCICore
}

// GetOCIFunctionsSettings returns OCI Functions settings (ocifunctions.ConfigProvider).
func (c *CLI) GetOCIFunctionsSettings() ocifunctionsbackend.Settings {
	return c.OCIFunctions
}

// GetOCIStreamingSettings returns OCI Streaming settings (ocistreaming.ConfigProvider).
func (c *CLI) GetOCIStreamingSettings() ocistreamingbackend.Settings {
	return c.OCIStreaming
}

// GetAMPSettings returns AMP settings (amp.ConfigProvider).
func (c *CLI) GetAMPSettings() ampbackend.Settings {
	return c.AMP
}

// GetOCIQueueSettings returns OCI Queue settings (ociqueue.ConfigProvider).
func (c *CLI) GetOCIQueueSettings() ociqueuebackend.Settings {
	return c.OCIQueue
}

// GetOCIContainerEngineSettings returns OKE settings (ocicontainerengine.ConfigProvider).
func (c *CLI) GetOCIContainerEngineSettings() ocioke.Settings {
	return c.OCIContainerEngine
}

// GetOCIContainerEngineEngine returns the OKE engine mode (ocicontainerengine.EngineConfigProvider).
func (c *CLI) GetOCIContainerEngineEngine() string {
	return c.engineMode("oci-oke-engine", c.OCIContainerEngine.Engine)
}

// GetOCIMySQLSettings returns OCI MySQL settings (ocimysql.ConfigProvider).
func (c *CLI) GetOCIMySQLSettings() ocimysqlbackend.Settings {
	return c.OCIMySQL
}

// GetOCIMySQLEngine returns the OCI MySQL engine mode (ocimysql.EngineConfigProvider).
func (c *CLI) GetOCIMySQLEngine() string {
	return c.engineMode("oci-mysql-engine", c.OCIMySQL.Engine)
}

// GetOCIDatabaseEngine returns the OCI Database engine mode (ocidatabase.EngineConfigProvider).
func (c *CLI) GetOCIDatabaseEngine() string {
	return c.engineMode("oci-database-engine", c.OCIDatabase.Engine)
}

// GetOCINotificationsSettings returns OCI Notifications settings (ocinotifications.ConfigProvider).
func (c *CLI) GetOCINotificationsSettings() ocinotificationsbackend.Settings {
	return c.OCINotifications
}

// GetAzureTableSettings returns Azure Table settings (azuretable.ConfigProvider).
func (c *CLI) GetAzureTableSettings() azuretablebackend.Settings {
	return c.AzureTable
}

// GetIoTSettings returns IoT settings (iot.ConfigProvider).
func (c *CLI) GetIoTSettings() iotbackend.Settings {
	return c.IoT
}

// GetCosmosDBSettings returns Cosmos DB settings (cosmosdb.ConfigProvider).
func (c *CLI) GetCosmosDBSettings() cosmosdbbackend.Settings {
	return c.CosmosDB
}

// GetAzureAppConfigSettings returns Azure App Configuration settings
// (azureappconfig.ConfigProvider).
func (c *CLI) GetAzureAppConfigSettings() azureappconfigbackend.Settings {
	return c.AzureAppConfig
}

// GetAzureSearchSettings returns Azure AI Search settings (azuresearch.ConfigProvider).
func (c *CLI) GetAzureSearchSettings() azuresearchbackend.Settings { return c.AzureSearch }

// GetAzureRedisSettings returns Azure Cache for Redis settings (azureredis.ConfigProvider).
func (c *CLI) GetAzureRedisSettings() azureredisbackend.Settings { return c.AzureRedis }

// GetAzureSQLSettings returns Azure SQL Database settings (azuresql.ConfigProvider).
func (c *CLI) GetAzureSQLSettings() azuresqlbackend.Settings { return c.AzureSQL }

// GetAzureEventGridSettings returns Azure Event Grid settings
// (azureeventgrid.ConfigProvider).
func (c *CLI) GetAzureEventGridSettings() azureeventgridbackend.Settings {
	return c.AzureEventGrid
}

// GetAzureEventHubsSettings returns Azure Event Hubs settings
// (azureeventhubs.ConfigProvider).
func (c *CLI) GetAzureEventHubsSettings() azureeventhubsbackend.Settings {
	return c.AzureEventHubs
}

// GetAzureServiceBusSettings returns Azure Service Bus settings
// (azureservicebus.ConfigProvider).
func (c *CLI) GetAzureServiceBusSettings() azureservicebusbackend.Settings {
	return c.AzureServiceBus
}

// GetAzureARMSettings returns Azure Resource Manager settings
// (azurearm.ConfigProvider).
func (c *CLI) GetAzureARMSettings() azurearmbackend.Settings {
	s := c.AzureARM
	if s.FlexDumpDir == "" && c.Persist {
		s.FlexDumpDir = filepath.Join(c.resolvedDataDir(), "azure-flex-dumps")
	}

	return s
}

// GetAzureStorageVHostSettings returns the shared Azure Storage
// virtual-hosted listener's settings
// (azurestoragevhost.ConfigProvider).
func (c *CLI) GetAzureStorageVHostSettings() azurestoragevhostbackend.Settings {
	return c.AzureStorageVHost
}

// GetAzureStorageVHostPort returns the shared Azure Storage virtual-hosted
// listener's actual configured port (azurearm.VHostPortProvider), so
// azurearm.Provider.Init can fail fast if it disagrees with
// --azure-arm-storage-vhost-port instead of silently advertising a port
// nothing answers on.
func (c *CLI) GetAzureStorageVHostPort() int {
	return c.AzureStorageVHost.Port
}

// GetAzureServiceBusPort returns the Azure Service Bus listener's actual
// configured port (azurearm.ServiceBusPortProvider), so
// azurearm.Provider.Init can fail fast if it disagrees with
// --azure-arm-servicebus-port instead of silently advertising a port
// nothing answers on.
func (c *CLI) GetAzureServiceBusPort() int {
	return c.AzureServiceBus.Port
}

// GetS3Endpoint returns the configured S3 endpoint (s3.ConfigProvider).
func (c *CLI) GetS3Endpoint() string {
	s3Port := strings.TrimPrefix(c.Port, ":")

	return "localhost:" + s3Port
}

// GetEndpoint returns the base HTTP endpoint URL for this Gopherstack instance.
func (c *CLI) GetEndpoint() string {
	port := strings.TrimPrefix(c.Port, ":")

	return "http://localhost:" + port
}

// EndpointStrategies returns the *_ENDPOINT_STRATEGY selections (endpointstrategy.Provider).
func (c *CLI) EndpointStrategies() endpointstrategy.Config {
	return c.Endpoints.Config(c.GetS3Endpoint())
}

// GetEventBridgeSettings returns EventBridge settings (eventbridge.ConfigProvider).
func (c *CLI) GetEventBridgeSettings() ebbackend.Settings {
	return c.EventBridge
}

// GetSQSSettings returns SQS settings (sqs.SettingsProvider).
func (c *CLI) GetSQSSettings() sqsbackend.Settings {
	return c.SQS
}

// GetLambdaSettings returns Lambda settings (lambda.SettingsProvider).
func (c *CLI) GetLambdaSettings() lambdabackend.Settings {
	return c.Lambda
}

// GetStepFunctionsSettings returns Step Functions settings (stepfunctions.SettingsProvider).
func (c *CLI) GetStepFunctionsSettings() sfnbackend.Settings {
	return c.StepFunctions
}

// GetSSMSettings returns SSM settings (ssm.ConfigProvider).
func (c *CLI) GetSSMSettings() ssmbackend.Settings {
	return c.SSM
}

// GetKMSSettings returns KMS settings (kms.ConfigProvider).
func (c *CLI) GetKMSSettings() kmsbackend.Settings {
	return c.KMS
}

// GetSTSSettings returns STS settings (sts.ConfigProvider).
func (c *CLI) GetSTSSettings() stsbackend.Settings {
	return c.STS
}

// GetSettings returns the dashboard configuration settings.
func (c *CLI) GetSettings() dashboard.Settings {
	return dashboard.Settings{
		AccountID:           c.AccountID,
		Region:              c.Region,
		LatencyMs:           c.LatencyMs,
		EnforceIAM:          c.EnforceIAM,
		AutoPurgeTTL:        c.AutoPurgeTTL,
		JanitorTimeout:      c.JanitorTimeout,
		LogLevel:            c.LogLevel,
		Port:                c.Port,
		DNSListenAddr:       c.DNSListenAddr,
		DNSResolveIP:        c.DNSResolveIP,
		OpenSearchEngine:    c.OpenSearchEngine,
		ElasticsearchEngine: c.ElasticsearchEngine,
		ElastiCacheEngine:   c.ElastiCacheEngine,
		Persist:             c.Persist,
		Demo:                c.Demo,
		DataDir:             c.DataDir,
		PortRangeStart:      c.PortRangeStart,
		PortRangeEnd:        c.PortRangeEnd,
		InitScriptTimeout:   c.InitScriptTimeout,
		InitDirs:            slices.Clone(c.InitDirs),

		// Service settings
		S3: dashboard.S3Settings{
			DefaultRegion:       c.S3.DefaultRegion,
			JanitorInterval:     c.S3.JanitorInterval,
			CompressionMinBytes: c.S3.CompressionMinBytes,
		},
		Lambda: dashboard.LambdaSettings{
			DockerHost:       c.Lambda.DockerHost,
			ContainerRuntime: c.Lambda.ContainerRuntime,
			PoolSize:         c.Lambda.PoolSize,
			IdleTimeout:      c.Lambda.IdleTimeout,
			MaxRuntimes:      c.Lambda.MaxRuntimes,
		},
		DynamoDB: dashboard.DynamoDBSettings{
			DefaultRegion:     c.DynamoDB.DefaultRegion,
			JanitorInterval:   c.DynamoDB.JanitorInterval,
			CreateDelay:       c.DynamoDB.CreateDelay,
			EnforceThroughput: c.DynamoDB.EnforceThroughput,
		},
		EC2: dashboard.EC2Settings{
			JanitorInterval:  c.EC2.JanitorInterval,
			TerminatedTTL:    c.EC2.TerminatedTTL,
			CancelledSpotTTL: c.EC2.CancelledSpotTTL,
		},
		Backup: dashboard.BackupSettings{
			JanitorInterval: c.Backup.JanitorInterval,
			JobTTL:          c.Backup.JobTTL,
		},
		STS: dashboard.STSSettings{
			JanitorInterval: c.STS.JanitorInterval,
		},
		XRay: dashboard.XRaySettings{
			JanitorInterval: c.XRay.JanitorInterval,
			TraceTTL:        c.XRay.TraceTTL,
		},
		SSM: dashboard.SSMSettings{
			JanitorInterval: c.SSM.JanitorInterval,
			CommandTTL:      c.SSM.CommandTTL,
		},
		CodeBuild: dashboard.CodeBuildSettings{
			JanitorInterval: c.CodeBuild.JanitorInterval,
			BuildTTL:        c.CodeBuild.BuildTTL,
		},
		CloudWatchLogs: dashboard.CloudWatchLogsSettings{
			JanitorInterval:  c.CloudWatchLogs.JanitorInterval,
			MaxRetentionDays: c.CloudWatchLogs.MaxRetentionDays,
		},
		SES: dashboard.SESSettings{
			JanitorInterval: c.SES.JanitorInterval,
			EmailTTL:        c.SES.EmailTTL,
		},
		Batch: dashboard.BatchSettings{
			JanitorInterval:   c.Batch.JanitorInterval,
			InactiveJobDefTTL: c.Batch.InactiveJobDefTTL,
			CompletedJobTTL:   c.Batch.CompletedJobTTL,
		},
		FIS: dashboard.FISSettings{
			JanitorInterval: c.FIS.JanitorInterval,
			ExperimentTTL:   c.FIS.ExperimentTTL,
		},
		EMR: dashboard.EMRSettings{
			JanitorInterval: c.EMR.JanitorInterval,
			TerminatedTTL:   c.EMR.TerminatedTTL,
		},
		Athena: dashboard.AthenaSettings{
			JanitorInterval: c.Athena.JanitorInterval,
			ExecutionTTL:    c.Athena.ExecutionTTL,
		},
		Kinesis: dashboard.KinesisSettings{
			JanitorInterval: c.Kinesis.JanitorInterval,
		},
		KMS: dashboard.KMSSettings{
			JanitorInterval: c.KMS.JanitorInterval,
		},
		StepFunctions: dashboard.StepFunctionsSettings{
			JanitorInterval:    c.StepFunctions.JanitorInterval,
			ExecutionRetention: c.StepFunctions.ExecutionRetention,
		},
	}
}

// UpdateSettings updates both the CLI state and the shared GlobalConfig pointer.
func (c *CLI) UpdateSettings(s dashboard.Settings) {
	c.AccountID = s.AccountID
	c.Region = s.Region
	c.LatencyMs = s.LatencyMs
	c.EnforceIAM = s.EnforceIAM
	c.AutoPurgeTTL = s.AutoPurgeTTL
	c.JanitorTimeout = s.JanitorTimeout
	c.LogLevel = s.LogLevel
	c.Port = s.Port
	c.DNSListenAddr = s.DNSListenAddr
	c.DNSResolveIP = s.DNSResolveIP
	c.OpenSearchEngine = s.OpenSearchEngine
	c.ElasticsearchEngine = s.ElasticsearchEngine
	c.ElastiCacheEngine = s.ElastiCacheEngine
	c.Persist = s.Persist
	c.Demo = s.Demo
	c.DataDir = s.DataDir
	c.PortRangeStart = s.PortRangeStart
	c.PortRangeEnd = s.PortRangeEnd
	c.InitScriptTimeout = s.InitScriptTimeout
	c.InitDirs = slices.Clone(s.InitDirs)

	c.applyServiceSettings(s)

	if c.globalConfig != nil {
		c.globalConfig.Update(
			s.AccountID,
			s.Region,
			s.LatencyMs,
			s.JanitorTimeout,
			s.EnforceIAM,
			s.AutoPurgeTTL,
		)
	}
}

// applyServiceSettings copies per-service settings from s into c.
func (c *CLI) applyServiceSettings(s dashboard.Settings) {
	c.S3.DefaultRegion = s.S3.DefaultRegion
	c.S3.JanitorInterval = s.S3.JanitorInterval
	c.S3.CompressionMinBytes = s.S3.CompressionMinBytes

	c.Lambda.DockerHost = s.Lambda.DockerHost
	c.Lambda.ContainerRuntime = s.Lambda.ContainerRuntime
	c.Lambda.PoolSize = s.Lambda.PoolSize
	c.Lambda.IdleTimeout = s.Lambda.IdleTimeout
	c.Lambda.MaxRuntimes = s.Lambda.MaxRuntimes

	c.DynamoDB.DefaultRegion = s.DynamoDB.DefaultRegion
	c.DynamoDB.JanitorInterval = s.DynamoDB.JanitorInterval
	c.DynamoDB.CreateDelay = s.DynamoDB.CreateDelay
	c.DynamoDB.EnforceThroughput = s.DynamoDB.EnforceThroughput

	c.EC2.JanitorInterval = s.EC2.JanitorInterval
	c.EC2.TerminatedTTL = s.EC2.TerminatedTTL
	c.EC2.CancelledSpotTTL = s.EC2.CancelledSpotTTL

	c.Backup.JanitorInterval = s.Backup.JanitorInterval
	c.Backup.JobTTL = s.Backup.JobTTL

	c.STS.JanitorInterval = s.STS.JanitorInterval

	c.XRay.JanitorInterval = s.XRay.JanitorInterval
	c.XRay.TraceTTL = s.XRay.TraceTTL

	c.SSM.JanitorInterval = s.SSM.JanitorInterval
	c.SSM.CommandTTL = s.SSM.CommandTTL

	c.CodeBuild.JanitorInterval = s.CodeBuild.JanitorInterval
	c.CodeBuild.BuildTTL = s.CodeBuild.BuildTTL

	c.CloudWatchLogs.JanitorInterval = s.CloudWatchLogs.JanitorInterval
	c.CloudWatchLogs.MaxRetentionDays = s.CloudWatchLogs.MaxRetentionDays

	c.SES.JanitorInterval = s.SES.JanitorInterval
	c.SES.EmailTTL = s.SES.EmailTTL

	c.Batch.JanitorInterval = s.Batch.JanitorInterval
	c.Batch.InactiveJobDefTTL = s.Batch.InactiveJobDefTTL
	c.Batch.CompletedJobTTL = s.Batch.CompletedJobTTL

	c.FIS.JanitorInterval = s.FIS.JanitorInterval
	c.FIS.ExperimentTTL = s.FIS.ExperimentTTL

	c.EMR.JanitorInterval = s.EMR.JanitorInterval
	c.EMR.TerminatedTTL = s.EMR.TerminatedTTL

	c.Athena.JanitorInterval = s.Athena.JanitorInterval
	c.Athena.ExecutionTTL = s.Athena.ExecutionTTL

	c.Kinesis.JanitorInterval = s.Kinesis.JanitorInterval
	c.KMS.JanitorInterval = s.KMS.JanitorInterval

	c.StepFunctions.JanitorInterval = s.StepFunctions.JanitorInterval
	c.StepFunctions.ExecutionRetention = s.StepFunctions.ExecutionRetention
}

func (c *CLI) SaveConfig() error {
	if c.Demo {
		return nil
	}
	p := filepath.Join(c.resolvedDataDir(), configFilename)
	dir := filepath.Dir(p)

	if err := os.MkdirAll(dir, configDirPerm); err != nil {
		return fmt.Errorf("failed to create config directory: %w", err)
	}

	cfg := cliconfig.PersistableConfig{
		AccountID:           c.AccountID,
		Region:              c.Region,
		LatencyMs:           c.LatencyMs,
		EnforceIAM:          c.EnforceIAM,
		AutoPurgeTTL:        c.AutoPurgeTTL,
		JanitorTimeout:      c.JanitorTimeout,
		LogLevel:            c.LogLevel,
		PortRangeStart:      c.PortRangeStart,
		PortRangeEnd:        c.PortRangeEnd,
		Port:                c.Port,
		DNSListenAddr:       c.DNSListenAddr,
		DNSResolveIP:        c.DNSResolveIP,
		OpenSearchEngine:    c.OpenSearchEngine,
		ElasticsearchEngine: c.ElasticsearchEngine,
		ElastiCacheEngine:   c.ElastiCacheEngine,
		Persist:             c.Persist,
		Demo:                c.Demo,
		DataDir:             c.DataDir,
		InitScriptTimeout:   c.InitScriptTimeout,
		InitDirs:            slices.Clone(c.InitDirs),

		// Service settings
		S3:             c.S3,
		Lambda:         c.Lambda,
		DynamoDB:       c.DynamoDB,
		Backup:         c.Backup,
		STS:            c.STS,
		EC2:            c.EC2,
		XRay:           c.XRay,
		SSM:            c.SSM,
		CodeBuild:      c.CodeBuild,
		CloudWatchLogs: c.CloudWatchLogs,
		SES:            c.SES,
		Batch:          c.Batch,
		FIS:            c.FIS,
		EMR:            c.EMR,
		Athena:         c.Athena,
		Kinesis:        c.Kinesis,
		KMS:            c.KMS,
		StepFunctions:  c.StepFunctions,
	}

	data, err := json.Marshal(cfg, jsonx.V1(), jsontext.Multiline(true), jsontext.WithIndent("  "))
	if err != nil {
		return fmt.Errorf("failed to marshal config: %w", err)
	}

	return os.WriteFile(p, data, configFilePerm)
}

// LoadConfig loads the configuration from disk if it exists.
func (c *CLI) LoadConfig() error {
	if c.Demo {
		return nil
	}
	p := filepath.Join(c.resolvedDataDir(), configFilename)
	data, err := os.ReadFile(p)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}

		return fmt.Errorf("failed to read config: %w", err)
	}

	var cfg cliconfig.PersistableConfig
	if unmarshalErr := json.Unmarshal(data, &cfg, jsonx.V1()); unmarshalErr != nil {
		return fmt.Errorf("failed to unmarshal config: %w", unmarshalErr)
	}

	// Apply loaded settings to CLI
	c.AccountID = cfg.AccountID
	c.Region = cfg.Region
	c.LatencyMs = cfg.LatencyMs
	c.EnforceIAM = cfg.EnforceIAM
	c.AutoPurgeTTL = cfg.AutoPurgeTTL
	c.JanitorTimeout = cfg.JanitorTimeout
	c.LogLevel = cfg.LogLevel
	c.PortRangeStart = cfg.PortRangeStart
	c.PortRangeEnd = cfg.PortRangeEnd
	c.Port = cfg.Port
	c.DNSListenAddr = cfg.DNSListenAddr
	c.DNSResolveIP = cfg.DNSResolveIP
	c.OpenSearchEngine = cfg.OpenSearchEngine
	c.ElasticsearchEngine = cfg.ElasticsearchEngine
	c.ElastiCacheEngine = cfg.ElastiCacheEngine
	c.Persist = cfg.Persist
	c.Demo = cfg.Demo
	c.DataDir = cfg.DataDir
	c.InitScriptTimeout = cfg.InitScriptTimeout
	c.InitDirs = slices.Clone(cfg.InitDirs)

	// Service settings
	c.S3 = cfg.S3
	c.Lambda = cfg.Lambda
	c.DynamoDB = cfg.DynamoDB
	c.Backup = cfg.Backup
	c.STS = cfg.STS
	c.EC2 = cfg.EC2
	c.XRay = cfg.XRay
	c.SSM = cfg.SSM
	c.CodeBuild = cfg.CodeBuild
	c.CloudWatchLogs = cfg.CloudWatchLogs
	c.SES = cfg.SES
	c.Batch = cfg.Batch
	c.FIS = cfg.FIS
	c.EMR = cfg.EMR
	c.Athena = cfg.Athena
	c.Kinesis = cfg.Kinesis
	c.KMS = cfg.KMS
	c.StepFunctions = cfg.StepFunctions

	return nil
}

// GetAthenaSettings returns Athena settings (athena.ConfigProvider).
func (c *CLI) GetAthenaSettings() athenabackend.Settings {
	return c.Athena
}

// GetBackupSettings returns Backup settings (backup.ConfigProvider).
func (c *CLI) GetBackupSettings() backupbackend.Settings {
	return c.Backup
}

// GetVerifiedPermissionsSettings returns Verified Permissions settings (verifiedpermissions.ConfigProvider).
func (c *CLI) GetVerifiedPermissionsSettings() verifiedpermissionsbackend.Settings {
	return c.VerifiedPermissions
}

// GetBatchSettings returns Batch settings (batch.ConfigProvider).
func (c *CLI) GetBatchSettings() batchbackend.Settings {
	return c.Batch
}

// GetCloudWatchLogsSettings returns CloudWatch Logs settings (cloudwatchlogs.ConfigProvider).
func (c *CLI) GetCloudWatchLogsSettings() cwlogsbackend.Settings {
	return c.CloudWatchLogs
}

// GetCodeBuildSettings returns CodeBuild settings (codebuild.ConfigProvider).
func (c *CLI) GetCodeBuildSettings() codebuildbackend.Settings {
	st := c.CodeBuild
	st.Engine = c.engineMode("codebuild-engine", st.Engine)

	return st
}

// GetGlueSettings returns Glue settings (glue.ConfigProvider).
func (c *CLI) GetGlueSettings() gluebackend.Settings {
	st := c.Glue
	st.Engine = c.engineMode("glue-engine", st.Engine)

	return st
}

// GetDSQLSettings returns DSQL settings (dsql.ConfigProvider).
func (c *CLI) GetDSQLSettings() dsqlbackend.Settings {
	st := c.DSQL
	st.Engine = c.engineMode("dsql-engine", st.Engine)

	return st
}

// GetLambdaWebSettings returns Lambda Web Functions settings (lambdaweb.ConfigProvider).
func (c *CLI) GetLambdaWebSettings() lambdawebbackend.Settings {
	st := c.LambdaWeb
	st.Engine = c.engineMode("lambdaweb-engine", st.Engine)

	return st
}

// GetTranscribeSettings returns Transcribe settings (transcribe.ConfigProvider).
func (c *CLI) GetTranscribeSettings() transcribebackend.Settings {
	st := c.Transcribe
	st.Engine = c.engineMode("transcribe-engine", st.Engine)

	return st
}

// GetEC2Settings returns EC2 settings (ec2.ConfigProvider).
func (c *CLI) GetEC2Settings() ec2backend.Settings {
	return c.EC2
}

// GetEC2ComputeProvider returns the configured EC2 compute provider name
// ("inmemory" or "docker").
func (c *CLI) GetEC2ComputeProvider() string {
	if c.EC2Provider == "" {
		return "inmemory"
	}

	return c.EC2Provider
}

// GetEC2DockerComputeConfig returns the docker provider configuration for the
// EC2 service. The returned value is consumed by ec2.Provider.Init when the
// compute provider is "docker".
func (c *CLI) GetEC2DockerComputeConfig() ec2backend.DockerComputeConfig {
	return ec2backend.DockerComputeConfig{
		Image:      c.EC2DockerImage,
		Network:    c.EC2DockerNetwork,
		SSHHostIP:  c.EC2DockerSSHHostIP,
		Region:     c.Region,
		SSHPortMin: c.EC2DockerSSHPortMin,
		SSHPortMax: c.EC2DockerSSHPortMax,
		Flags:      c.EC2DockerFlags,
		EBSVolumes: c.EC2DockerEBSVolumes,
	}
}

// GetEMRSettings returns EMR settings (emr.ConfigProvider).
func (c *CLI) GetEMRSettings() emrbackend.Settings {
	return c.EMR
}

// GetFISSettings returns FIS settings (fis.ConfigProvider).
func (c *CLI) GetFISSettings() fisbackend.Settings {
	return c.FIS
}

// GetKinesisSettings returns Kinesis settings (kinesis.ConfigProvider).
func (c *CLI) GetKinesisSettings() kinesisbackend.Settings {
	return c.Kinesis
}

// GetDAXSettings returns DAX data-plane settings (dax.ConfigProvider).
func (c *CLI) GetDAXSettings() daxbackend.Settings {
	return c.DAX
}

// GetSESSettings returns SES settings (ses.ConfigProvider).
func (c *CLI) GetSESSettings() sesbackend.Settings {
	return c.SES
}

// GetXRaySettings returns X-Ray settings (xray.ConfigProvider).
func (c *CLI) GetXRaySettings() xraybackend.Settings {
	return c.XRay
}
