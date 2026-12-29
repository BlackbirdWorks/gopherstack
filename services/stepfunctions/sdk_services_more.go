package stepfunctions

import "maps"

// moreSDKServices are the remaining emulated services with an SDK client, served by sdkwire from embedded schema
// models; prefixes are the error-name prefixes of their aws-sdk integrations.
func moreSDKServices() map[string]sdkService {
	table := moreSDKServicesA()
	maps.Copy(table, moreSDKServicesB())

	return table
}

func moreSDKServicesA() map[string]sdkService {
	return map[string]sdkService{
		"accessanalyzer":            {prefix: "AccessAnalyzer"},
		"account":                   {prefix: "Account"},
		"acmpca":                    {prefix: "AcmPca"},
		"amplify":                   {prefix: "Amplify"},
		"appsync":                   {prefix: "AppSync"},
		"codedeploy":                {prefix: "CodeDeploy"},
		"codepipeline":              {prefix: "CodePipeline"},
		"iot":                       {prefix: "Iot"},
		"amp":                       {prefix: "Amp"},
		"apigatewaymanagementapi":   {prefix: "ApiGatewayManagementApi"},
		"appconfigdata":             {prefix: "AppConfigData"},
		"appintegrations":           {prefix: "AppIntegrations"},
		"applicationautoscaling":    {prefix: "ApplicationAutoScaling"},
		"appmesh":                   {prefix: "AppMesh"},
		"apprunner":                 {prefix: "AppRunner"},
		"appstream":                 {prefix: "AppStream"},
		"arczonalshift":             {prefix: "ArcZonalShift"},
		"backup":                    {prefix: "Backup"},
		"bcmdataexports":            {prefix: "BcmDataExports"},
		"bedrockagent":              {prefix: "BedrockAgent"},
		"bedrockagentcorecontrol":   {prefix: "BedrockAgentCoreControl"},
		"budgets":                   {prefix: "Budgets"},
		"cleanrooms":                {prefix: "CleanRooms"},
		"cloudcontrol":              {prefix: "CloudControl"},
		"cloudhsmv2":                {prefix: "CloudHsmV2"},
		"cloudtrail":                {prefix: "CloudTrail"},
		"codeartifact":              {prefix: "Codeartifact"},
		"codecommit":                {prefix: "CodeCommit"},
		"codeconnections":           {prefix: "CodeConnections"},
		"codegurureviewer":          {prefix: "CodeGuruReviewer"},
		"codestarconnections":       {prefix: "CodeStarConnections"},
		"cognitoidentity":           {prefix: "CognitoIdentity"},
		"configservice":             {prefix: "Config"},
		"connect":                   {prefix: "Connect"},
		"costandusagereportservice": {prefix: "CostAndUsageReport"},
		"costexplorer":              {prefix: "CostExplorer"},
		"databasemigrationservice":  {prefix: "DatabaseMigration"},
		"databrew":                  {prefix: "DataBrew"},
		"datasync":                  {prefix: "DataSync"},
		"dax":                       {prefix: "Dax"},
		"detective":                 {prefix: "Detective"},
		"directconnect":             {prefix: "DirectConnect"},
		"directoryservice":          {prefix: "Directory"},
		"dlm":                       {prefix: "Dlm"},
		"docdb":                     {prefix: "DocDb"},
		"dsql":                      {prefix: "Dsql"},
		"dynamodbstreams":           {prefix: "DynamoDbStreams"},
		"ecrpublic":                 {prefix: "EcrPublic"},
		"elasticbeanstalk":          {prefix: "ElasticBeanstalk"},
		"elasticloadbalancing":      {prefix: "ElasticLoadBalancing"},
		"elasticsearchservice":      {prefix: "Elasticsearch"},
		"emrserverless":             {prefix: "EmrServerless"},
		"fis":                       {prefix: "Fis"},
		"forecast":                  {prefix: "Forecast"},
		"fsx":                       {prefix: "Fsx"},
		"globalaccelerator":         {prefix: "GlobalAccelerator"},
		"grafana":                   {prefix: "Grafana"},
		"guardduty":                 {prefix: "GuardDuty"},
		"identitystore":             {prefix: "Identitystore"},
		"inspector2":                {prefix: "Inspector2"},
		"iotdataplane":              {prefix: "IoTDataPlane"},
		"iotwireless":               {prefix: "IoTWireless"},
		"kafkaconnect":              {prefix: "KafkaConnect"},
		"kinesisanalytics":          {prefix: "KinesisAnalytics"},
		"kinesisanalyticsv2":        {prefix: "KinesisAnalyticsV2"},
		"kinesisvideo":              {prefix: "KinesisVideo"},
		"lakeformation":             {prefix: "LakeFormation"},
		"lambdaweb":                 {prefix: "LambdaWeb"},
	}
}

func moreSDKServicesB() map[string]sdkService {
	return map[string]sdkService{
		"lightsail":                       {prefix: "Lightsail"},
		"macie2":                          {prefix: "Macie2"},
		"managedblockchain":               {prefix: "ManagedBlockchain"},
		"marketplaceentitlementservice":   {prefix: "MarketplaceEntitlement"},
		"marketplacemetering":             {prefix: "MarketplaceMetering"},
		"mediaconvert":                    {prefix: "MediaConvert"},
		"medialive":                       {prefix: "MediaLive"},
		"mediapackage":                    {prefix: "MediaPackage"},
		"mediastore":                      {prefix: "MediaStore"},
		"mediatailor":                     {prefix: "MediaTailor"},
		"memorydb":                        {prefix: "MemoryDb"},
		"mgn":                             {prefix: "Mgn"},
		"mwaa":                            {prefix: "Mwaa"},
		"neptune":                         {prefix: "Neptune"},
		"networkfirewall":                 {prefix: "NetworkFirewall"},
		"networkmanager":                  {prefix: "NetworkManager"},
		"networkmonitor":                  {prefix: "NetworkMonitor"},
		"oam":                             {prefix: "Oam"},
		"omics":                           {prefix: "Omics"},
		"opsworks":                        {prefix: "OpsWorks"},
		"outposts":                        {prefix: "Outposts"},
		"personalize":                     {prefix: "Personalize"},
		"personalizeruntime":              {prefix: "PersonalizeRuntime"},
		"pinpoint":                        {prefix: "Pinpoint"},
		"polly":                           {prefix: "Polly"},
		"pricing":                         {prefix: "Pricing"},
		"quicksight":                      {prefix: "QuickSight"},
		"ram":                             {prefix: "Ram"},
		"rdsdata":                         {prefix: "RdsData"},
		"redshiftserverless":              {prefix: "RedshiftServerless"},
		"resiliencehub":                   {prefix: "ResilienceHub"},
		"resourceexplorer2":               {prefix: "ResourceExplorer2"},
		"resourcegroups":                  {prefix: "ResourceGroups"},
		"resourcegroupstaggingapi":        {prefix: "ResourceGroupsTaggingApi"},
		"rolesanywhere":                   {prefix: "RolesAnywhere"},
		"route53recoverycluster":          {prefix: "Route53RecoveryCluster"},
		"route53recoverycontrolconfig":    {prefix: "Route53RecoveryControlConfig"},
		"route53recoveryreadiness":        {prefix: "Route53RecoveryReadiness"},
		"route53resolver":                 {prefix: "Route53Resolver"},
		"rum":                             {prefix: "Rum"},
		"s3files":                         {prefix: "S3Files"},
		"s3vectors":                       {prefix: "S3Vectors"},
		"sagemakerruntime":                {prefix: "SageMakerRuntime"},
		"securityhub":                     {prefix: "SecurityHub"},
		"serverlessapplicationrepository": {prefix: "ServerlessApplicationRepository"},
		"servicecatalog":                  {prefix: "ServiceCatalog"},
		"servicediscovery":                {prefix: "ServiceDiscovery"},
		"servicequotas":                   {prefix: "ServiceQuotas"},
		"shield":                          {prefix: "Shield"},
		"signin":                          {prefix: "Signin"},
		"sso":                             {prefix: "Sso"},
		"ssoadmin":                        {prefix: "SsoAdmin"},
		"ssooidc":                         {prefix: "SsoOidc"},
		"support":                         {prefix: "Support"},
		"swf":                             {prefix: "Swf"},
		"timestreaminfluxdb":              {prefix: "TimestreamInfluxDb"},
		"transfer":                        {prefix: "Transfer"},
		"verifiedpermissions":             {prefix: "VerifiedPermissions"},
		"vpclattice":                      {prefix: "VpcLattice"},
		"waf":                             {prefix: "Waf"},
		"wafv2":                           {prefix: "Wafv2"},
		"workmail":                        {prefix: "WorkMail"},
		"workspaces":                      {prefix: "WorkSpaces"},
		"xray":                            {prefix: "XRay"},
	}
}

// canonicalSDKService maps the service names Step Functions documents for aws-sdk resources to the SDK module
// keys the table and sdkwire registry use; other names pass through.
func canonicalSDKService(name string) string {
	switch name {
	case "config":
		return "configservice"
	case "costandusagereport":
		return "costandusagereportservice"
	case "databasemigration":
		return "databasemigrationservice"
	case "directory":
		return "directoryservice"
	case "elasticsearch":
		return "elasticsearchservice"
	case "marketplaceentitlement":
		return "marketplaceentitlementservice"
	default:
		return name
	}
}
