package app

import (
	"context"
	"fmt"
	"net/http"

	"github.com/blackbirdworks/gopherstack/dashboard"
	"github.com/blackbirdworks/gopherstack/pkgs/chaos"
	"github.com/blackbirdworks/gopherstack/pkgs/logger"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	"github.com/blackbirdworks/gopherstack/pkgs/telemetry"
	appconfigbackend "github.com/blackbirdworks/gopherstack/services/appconfig"
	appconfigdatabackend "github.com/blackbirdworks/gopherstack/services/appconfigdata"
	cfnbackend "github.com/blackbirdworks/gopherstack/services/cloudformation"
	cloudfrontbackend "github.com/blackbirdworks/gopherstack/services/cloudfront"
	cfkvsbackend "github.com/blackbirdworks/gopherstack/services/cloudfrontkeyvaluestore"
	daxbackend "github.com/blackbirdworks/gopherstack/services/dax"
	ddbbackend "github.com/blackbirdworks/gopherstack/services/dynamodb"
	dynamodbstreamsbackend "github.com/blackbirdworks/gopherstack/services/dynamodbstreams"
	ocioke "github.com/blackbirdworks/gopherstack/services/ocicontainerengine"
	ocicorebackend "github.com/blackbirdworks/gopherstack/services/ocicore"
	ocidatabase "github.com/blackbirdworks/gopherstack/services/ocidatabase"
	ocifunctionsbackend "github.com/blackbirdworks/gopherstack/services/ocifunctions"
	ociidentitybackend "github.com/blackbirdworks/gopherstack/services/ociidentity"
	ocimysqlbackend "github.com/blackbirdworks/gopherstack/services/ocimysql"
	ocinotificationsbackend "github.com/blackbirdworks/gopherstack/services/ocinotifications"
	ociobjectstoragebackend "github.com/blackbirdworks/gopherstack/services/ociobjectstorage"
	ociqueuebackend "github.com/blackbirdworks/gopherstack/services/ociqueue"
	ocistreamingbackend "github.com/blackbirdworks/gopherstack/services/ocistreaming"
	ocivaultbackend "github.com/blackbirdworks/gopherstack/services/ocivault"
)

// serviceByName builds a lookup map from service Name() to the service instance.
func serviceByName(services []service.Registerable) map[string]service.Registerable {
	m := make(map[string]service.Registerable, len(services))
	for _, svc := range services {
		m[svc.Name()] = svc
	}

	return m
}

// initializeServices initializes all service providers, wires the
// cross-service integrations that need another service's handler, then
// registers CloudFormation and the dashboard last. The three phases mirror
// what each step depends on: independent providers, providers needing
// another service's already-initialized handler, and providers needing the
// full service registry (CloudFormation, then the dashboard).
func initializeServices(appCtx *service.AppContext) ([]service.Registerable, error) {
	services, err := initIndependentServices(appCtx)
	if err != nil {
		return nil, err
	}

	// Store handlers in CLI so dashboard and CloudFormation can access them.
	if cli, ok := appCtx.Config.(*CLI); ok {
		storeCLIHandlers(cli, services)
		wireLifecycleDelays(serviceByName(services), cli.Lifecycle)
	}

	// Build name-based lookup for cross-service wiring.
	byName := serviceByName(services)

	if cli, ok := appCtx.Config.(*CLI); ok {
		wireTransferSFTP(cli.TransferSFTP, cli.TransferSFTPHost, byName)
		wireSecurityGroupEnforcement(cli.EnforceSecurityGroups, byName)
		wireServiceQuotas(cli.EnforceServiceQuotas, byName)
	}

	wireCrossServiceDependencies(appCtx, services, byName)

	services, err = registerCloudFormationAndDashboard(appCtx, services, byName)
	if err != nil {
		return nil, err
	}

	// Record the service count so the metrics dashboard (and Prometheus scrape)
	// can surface it alongside the health endpoint's "services" field.
	telemetry.SetServiceCount(len(services))

	// The router sorts services by MatchPriority() at startup, so registration order
	// does not affect routing correctness.
	return services, nil
}

// initIndependentServices constructs every service provider that has no
// dependency on another service's handler at init time.
func initIndependentServices(appCtx *service.AppContext) ([]service.Registerable, error) {
	providers := getServiceProviders()
	services := make([]service.Registerable, 0, len(providers))

	for _, provider := range providers {
		svc, err := provider.Init(appCtx)
		if err != nil {
			return nil, fmt.Errorf("failed to init %s: %w", provider.Name(), err)
		}

		services = append(services, svc)
	}

	return services, nil
}

// wireCrossServiceDependencies wires every cross-service integration that
// needs another service's already-initialized handler. It dispatches, in
// the original registration order, to helpers grouped by what the
// dependencies are (messaging/eventing, Step Functions, SSM/Kinesis key and
// notification wiring, API Gateway, event-source pollers,
// compute/observability, CloudWatch Logs metric emitters, storage/secrets,
// AppSync/streams, Scheduler/Pipes, and governance) rather than by an
// arbitrary line-count split.
func wireCrossServiceDependencies(
	appCtx *service.AppContext,
	services []service.Registerable,
	byName map[string]service.Registerable,
) {
	wireMessagingAndEventingIntegrations(byName)

	cli, _ := appCtx.Config.(*CLI)
	wireCostMetering(byName, cli != nil && cli.CostResourceLevelData)

	wireStepFunctionsIntegrations(byName)
	wireParameterAndKeyIntegrations(byName)
	wireAPIGatewayIntegrations(byName)
	wireS3Options(appCtx, byName)
	wireEventSourcePollers(byName)
	wireDAXDynamoDB(appCtx.JanitorCtx, byName["DAX"], byName["DynamoDB"])
	wireComputeAndObservabilityIntegrations(appCtx, byName)
	wireCWLogsMetricEmitters(byName)
	wireServiceMetrics(appCtx.JanitorCtx, byName)
	wireRDSAutoPauseMetrics(appCtx.JanitorCtx, byName)
	wireInspector2AMIResolver(byName["Inspector2"], byName["EC2"])
	wireS3VectorsLogTargets(byName["S3Vectors"], byName["S3"])
	wireStorageAndSecretsIntegrations(byName)
	wireAppSyncAndStreamsIntegrations(byName, sigV4SecretOf(appCtx))
	wireAMPDataPlaneAuth(appCtx, byName)
	wireSchedulerAndPipesIntegrations(byName)
	wireGovernanceIntegrations(byName, services)
	wireOCIStreamingVault(byName)
	wireOCIIdentityKeys(byName)
	wireOCILoggingMonitoring(byName)
	wireOCIQueueNotifications(byName)
	wireOCIContainerEngine(byName)
	wireOCIMySQL(byName)
	wireOCINoSQL(byName)
	wireOCIAPIGateway(byName)
	wireOCIEvents(byName)
	wireOCILoadBalancer(byName)
	wireOCIArtifacts(byName)
	wireOCIContainerInstances(byName)
	wireOCIDNS(byName)
	wireOCIDatabase(byName)
	wireOCIFileStorage(byName)
	wireOCIObjectStoragePrivateEndpoints(byName)
	wireOCICoreVault(byName)
	wireOCIKeyLookups(byName)
	wireOCIFunctionsLinks(byName)
}

// wireOCIStreamingVault lets OCI Streaming validate customEncryptionKey references against OCI Vault keys.
func wireOCIStreamingVault(byName map[string]service.Registerable) {
	streamingH, sok := byName["OCIStreaming"].(*ocistreamingbackend.Handler)
	vaultH, vok := byName["OCIVault"].(*ocivaultbackend.Handler)

	if sok && vok {
		streamingH.Backend.SetKeyChecker(vaultH.Backend.KeyState)
	}

	if osH, ook := byName["OCIObjectStorage"].(*ociobjectstoragebackend.Handler); ook && vok {
		osH.Backend.SetKeyChecker(vaultH.Backend.KeyState)
		vaultH.Backend.SetBlobStore(osH.Backend)
	}

	if dbH, dok := byName["OCIDatabase"].(*ocidatabase.Handler); dok && vok {
		vaultH.Backend.SetAdbTarget(dbH.Backend)
	}

	if coreH, cok := byName["OCICore"].(*ocicorebackend.Handler); cok && vok {
		vaultH.Backend.SetSubnetResolver(func(id string) (string, bool) {
			ref, found := coreH.Backend.LookupSubnet(id)

			return ref.CidrBlock, found
		})
	}

	if fnH, fok := byName["OCIFunctions"].(*ocifunctionsbackend.Handler); fok && vok {
		vaultH.Backend.SetFunctionInvoker(func(ctx context.Context, fnID string, body []byte) error {
			out, err := fnH.Backend.Invoke(ctx, fnID, ocifunctionsbackend.InvokeIn{Body: body})
			if err != nil {
				return err
			}

			if out.Status >= http.StatusMultipleChoices {
				return fmt.Errorf("%w: status %d", ocivaultbackend.ErrFunctionFailed, out.Status)
			}

			return nil
		})
	}
}

// wireOCIQueueNotifications lets OCI Queue validate customEncryptionKeyId against OCI Vault keys and lets OCI
// Notifications invoke OCI Functions for ORACLE_FUNCTIONS subscriptions.
func wireOCIQueueNotifications(byName map[string]service.Registerable) {
	if queueH, ok := byName["OCIQueue"].(*ociqueuebackend.Handler); ok {
		if vaultH, found := byName["OCIVault"].(*ocivaultbackend.Handler); found {
			queueH.Backend.SetKeyChecker(vaultH.Backend.KeyState)
		}
	}

	if notifyH, ok := byName["OCINotifications"].(*ocinotificationsbackend.Handler); ok {
		if fnH, found := byName["OCIFunctions"].(*ocifunctionsbackend.Handler); found {
			notifyH.Backend.SetFunctionInvoker(
				func(ctx context.Context, fnID string, h http.Header, body []byte) error {
					_, err := fnH.Backend.Invoke(ctx, fnID, ocifunctionsbackend.InvokeIn{Header: h, Body: body})

					return err
				})
		}
	}
}

// wireOCIIdentityKeys lets API keys uploaded through OCI Identity authenticate requests to every OCI service.
func wireOCIIdentityKeys(byName map[string]service.Registerable) {
	identityH, ok := byName["OCIIdentity"].(*ociidentitybackend.Handler)
	if !ok {
		return
	}

	if h, found := byName["OCIObjectStorage"].(*ociobjectstoragebackend.Handler); found {
		h.Backend.Auth.Link(identityH.Backend.Auth)
		h.Backend.SetTagLookup(identityH.Backend.TagDefinition)
		identityH.Backend.AddCompartmentUsage(h.Backend.HoldsInCompartment)
	}

	if h, found := byName["OCIVault"].(*ocivaultbackend.Handler); found {
		h.Backend.Auth.Link(identityH.Backend.Auth)
		h.Backend.SetTagLookup(identityH.Backend.TagDefinition)
	}

	if h, found := byName["OCIStreaming"].(*ocistreamingbackend.Handler); found {
		h.Backend.Auth.Link(identityH.Backend.Auth)
		h.Backend.SetTokenVerifier(func(user, token string) bool {
			_, valid := identityH.Backend.VerifyAuthToken(user, token)

			return valid
		})
		h.Backend.SetTagLookup(identityH.Backend.TagDefinition)
		identityH.Backend.AddCompartmentUsage(h.Backend.HoldsInCompartment)
	}

	if h, found := byName["OCIFunctions"].(*ocifunctionsbackend.Handler); found {
		h.Backend.Auth.Link(identityH.Backend.Auth)
		h.Backend.SetTagLookup(identityH.Backend.TagDefinition)
	}

	if h, found := byName["OCICore"].(*ocicorebackend.Handler); found {
		h.Backend.Auth.Link(identityH.Backend.Auth)
		h.Backend.SetCompartmentChecker(identityH.Backend.CompartmentActive)
		h.Backend.SetTagLookup(identityH.Backend.TagDefinition)
	}

	if h, found := byName["OCIQueue"].(*ociqueuebackend.Handler); found {
		h.Backend.Auth.Link(identityH.Backend.Auth)
		h.Backend.SetTagLookup(identityH.Backend.TagDefinition)
	}

	if h, found := byName["OCINotifications"].(*ocinotificationsbackend.Handler); found {
		h.Backend.Auth.Link(identityH.Backend.Auth)
		h.Backend.SetTagLookup(identityH.Backend.TagDefinition)
	}

	if h, found := byName["OCIContainerEngine"].(*ocioke.Handler); found {
		h.Backend.Auth.Link(identityH.Backend.Auth)
		h.Backend.SetCompartmentChecker(identityH.Backend.CompartmentActive)
		h.Backend.SetTagLookup(identityH.Backend.TagDefinition)
	}

	if h, found := byName["OCIMySQL"].(*ocimysqlbackend.Handler); found {
		h.Backend.Auth.Link(identityH.Backend.Auth)
		h.Backend.SetCompartmentChecker(identityH.Backend.CompartmentActive)
	}
}

// wireMessagingAndEventingIntegrations wires SNS, SQS, EventBridge, and S3
// notification delivery.
func wireMessagingAndEventingIntegrations(byName map[string]service.Registerable) {
	// Wire SNS→SQS delivery: when SNS publishes a message, deliver it to SQS queues.
	wireSNSToSQS(byName["SNS"], byName["SQS"])

	// Wire SNS→Lambda and SNS→Firehose subscription delivery, plus the SQS sender
	// used for Lambda/Firehose subscription DLQ redelivery.
	wireSNSToLambdaFirehose(byName["SNS"], byName["Lambda"], byName["Firehose"], byName["SQS"])

	// Wire SQS → CloudWatch metric emission for NumberOfMessagesSent/Received/Deleted.
	wireSQSMetrics(byName["SQS"], byName["CloudWatch"])

	// Wire EventBridge target fan-out: deliver events to Lambda, SQS, SNS, Kinesis,
	// Firehose, ECS, Step Functions, CloudWatch Logs, and API Destination targets.
	wireEventBridgeDelivery(
		byName["EventBridge"],
		byName["Lambda"],
		byName["SQS"],
		byName["SNS"],
		byName["Kinesis"],
		byName["Firehose"],
		byName["ECS"],
		byName["StepFunctions"],
		byName["CloudWatchLogs"],
	)
	wireEventBridgeJobTargets(byName)
	wireHTTPTargets(byName)

	// Wire S3 bucket notification delivery to SQS/SNS/Lambda targets.
	wireS3Notifications(
		byName["S3"],
		byName["SQS"],
		byName["SNS"],
		byName["Lambda"],
		byName["EventBridge"],
	)

	// Wire SES identity notification topics and configuration-set event
	// destinations to SNS, so bounce/complaint/delivery outcomes are
	// actually published instead of silently validated-and-stored.
	wireSESSNS(byName["SES"], byName["SNS"])
	wireSESInbound(byName)
	wireSESv2SNS(byName["SESv2"], byName["SNS"])
	wireCognitoMessageDelivery(byName["CognitoIDP"], byName["SES"], byName["SNS"], byName["STS"])
	wireCognitoCodeEncryption(byName["CognitoIDP"], byName["KMS"])
	wireBudgets(byName)
	wireSignin(byName)
	wireS3VectorsKMS(byName)
	wireGCPCMEK(byName)
	wireGCPPubSubIdentity(byName)
	wireAWSKeyLookups(byName)

	// Wire AWS Config's DeliverConfigSnapshot to S3 (and SNS, when a
	// delivery channel has a topic configured) so snapshot delivery is real.
	wireAWSConfigDelivery(byName["AWSConfig"], byName["S3"], byName["SNS"])

	// Wire Kinesis Data Streams channel S3 delivery: records put to a stream
	// with an ACTIVE channel are buffered and flushed to the channel's
	// S3DestinationConfiguration bucket (gopherstack-s781r).
	wireKinesisS3Delivery(byName["Kinesis"], byName["S3"])
}

// wireStepFunctionsIntegrations wires Step Functions' Lambda Task and
// direct service integrations.
func wireStepFunctionsIntegrations(byName map[string]service.Registerable) {
	// Wire Step Functions → Lambda Task integration.
	wireStepFunctionsLambda(byName["StepFunctions"], byName["Lambda"])

	// Wire Step Functions → SQS/SNS/DynamoDB/ECS/Glue/EventBridge/S3 service integrations.
	wireStepFunctionsServiceIntegrations(
		byName["StepFunctions"],
		byName["SQS"],
		byName["SNS"],
		byName["DynamoDB"],
		byName["ECS"],
		byName["Glue"],
		byName["EventBridge"],
		byName["S3"],
	)
}

// wireParameterAndKeyIntegrations wires SSM's KMS and EventBridge
// dependencies, and Kinesis's KMS dependency.
func wireParameterAndKeyIntegrations(byName map[string]service.Registerable) {
	// Wire SSM → KMS for SecureString encryption with customer-managed keys.
	wireSSMKMS(byName["SSM"], byName["KMS"])

	// Wire SSM → EventBridge so parameter-policy notifications are actually emitted.
	wireSSMParameterPolicyNotifications(byName["SSM"], byName["EventBridge"])

	// Wire Kinesis → KMS so StartStreamEncryption validates KeyId against real key state.
	wireKinesisKMS(byName["Kinesis"], byName["KMS"])
}

// wireAPIGatewayIntegrations wires API Gateway's Lambda proxy, Cognito
// authorizer, Cognito Lambda trigger, and WebSocket Management API
// integrations.
func wireAPIGatewayIntegrations(byName map[string]service.Registerable) {
	// Wire API Gateway → Lambda proxy integration.
	wireAPIGatewayLambda(byName["APIGateway"], byName["APIGatewayV2"], byName["Lambda"])

	// Wire API Gateway → SQS/SNS for AWS integrations (gopherstack-is2a).
	wireAPIGatewaySQSSNS(byName["APIGateway"], byName["SQS"], byName["SNS"])

	// Wire API Gateway → Cognito for JWT signature verification.
	wireAPIGatewayCognito(byName["APIGateway"], byName["APIGatewayV2"], byName["CognitoIDP"])

	// Wire Cognito User Pool Lambda triggers (PreSignUp, PostConfirmation,
	// PreTokenGeneration, CustomMessage) to the Lambda backend.
	wireCognitoLambdaTriggers(byName["CognitoIDP"], byName["Lambda"])

	// Wire API Gateway V2 -> API Gateway Management API for WebSocket connections.
	wireAPIGatewayManagementAPI(byName["APIGatewayV2"], byName["APIGatewayManagementAPI"])
}

// wireEventSourcePollers wires the Kinesis, SQS, and DynamoDB Streams event
// source mapping pollers that invoke Lambda.
func wireEventSourcePollers(byName map[string]service.Registerable) {
	// Wire Kinesis → Lambda event source mapping poller.
	wireKinesisLambda(byName["Kinesis"], byName["Lambda"])

	// Wire SQS → Lambda event source mapping poller.
	wireSQSLambda(byName["SQS"], byName["Lambda"])
	wireMSKLambda(byName["Kafka"], byName["Lambda"])
	wireMQLambda(byName["MQ"], byName["SecretsManager"], byName["Lambda"])

	// Wire DynamoDB Streams → Lambda event source mapping poller.
	wireDynamoDBStreamLambda(byName["DynamoDB"], byName["Lambda"])
}

// wireDAXDynamoDB points the DAX data plane at the shared DynamoDB backend so
// DAX clients see the tables created through the DynamoDB API.
func wireDAXDynamoDB(ctx context.Context, daxReg, ddbReg service.Registerable) {
	daxH, ok := daxReg.(*daxbackend.Handler)
	if !ok {
		return
	}

	ddbH, ok := ddbReg.(*ddbbackend.DynamoDBHandler)
	if !ok {
		return
	}

	db, ok := ddbH.Backend.(*ddbbackend.InMemoryDB)
	if !ok {
		if daxH.DataPlane != nil {
			logger.Load(ctx).WarnContext(ctx, "DAX data plane keeps a private store: DynamoDB backend is not in-memory",
				"backend", fmt.Sprintf("%T", ddbH.Backend))
		}

		return
	}

	daxH.SetDynamoDBBackend(db)
}

func wireNetworkManager(byName map[string]service.Registerable) {
	wireNetworkManagerEC2(byName["NetworkManager"], byName["EC2"])
	wireNetworkManagerDirectConnect(byName["NetworkManager"], byName["DirectConnect"])
}

// wireComputeAndObservabilityIntegrations wires Lambda async destinations,
// CloudWatch alarm/infra actions, Auto Scaling/ECS ELBv2 target
// registration, and CloudWatch Logs delivery from Lambda.
func wireComputeAndObservabilityIntegrations(appCtx *service.AppContext, byName map[string]service.Registerable) {
	// Wire Lambda async DeadLetterConfig / DestinationConfig delivery to SQS/SNS/Lambda.
	wireLambdaAsyncDestinations(byName["Lambda"], byName["SQS"], byName["SNS"])
	wireLambdaESMS3Destination(byName)

	// Wire CloudWatch alarm actions → SNS, Lambda, EC2, and Auto Scaling backends.
	wireCloudWatchAlarmActions(byName["CloudWatch"], byName["SNS"], byName["Lambda"])
	wireCloudWatchInfraActions(
		byName["CloudWatch"], byName["EC2"], byName["Autoscaling"],
	)

	// Wire FIS "aws:cloudwatch:alarm" stop conditions → CloudWatch's
	// alarm-state-change subscription (gopherstack-x842, gopherstack-9939).
	wireFISStopConditions(byName["FIS"], byName["CloudWatch"])
	wireFISTargetResolver(byName)
	wireResourceExplorer(byName)
	wireServiceCatalog(byName)
	wireAgentCore(byName)
	wireS3Files(byName)
	wireGCPScheduler(byName)
	wireGCPFunctions(byName)
	wireGCPBigQuery(byName)
	wireGCPSQL(byName)
	wireGCPLogging(byName)
	wireGCPMonitoring(byName)
	wireGCPStorageConsumers(byName)
	wireAzureData(byName)

	// Wire Auto Scaling → EC2 so scale-out launches real (mock) EC2 instances
	// and scale-in terminates them there too, instead of Auto Scaling
	// fabricating instance IDs with no EC2-side record.
	wireAutoScalingEC2(byName["Autoscaling"], byName["EC2"])

	// Wire Auto Scaling → ELBv2 so TargetGroupARNs membership changes
	// register/deregister real ELBv2 targets, instead of TargetGroupARNs
	// being stored and echoed with no effect on DescribeTargetHealth.
	wireAutoScalingELBv2(byName["Autoscaling"], byName["ELBv2"])

	// Wire Auto Scaling → classic ELB so LoadBalancerNames membership changes
	// register/deregister real ELB instances, instead of LoadBalancerNames
	// being stored and echoed with no effect on DescribeInstanceHealth.
	wireAutoScalingELB(byName["Autoscaling"], byName["ELB"])

	// Wire ECS → ELBv2 so tasks belonging to a service with LoadBalancers
	// configured register/deregister as real ELBv2 targets as they
	// reach/leave RUNNING, instead of Service.LoadBalancers being stored and
	// echoed with no effect on DescribeTargetHealth.
	wireECSELBv2(byName["ECS"], byName["ELBv2"])
	wireECSCloudMap(byName)

	// Wire CloudWatch Logs → Lambda log delivery.
	wireLambdaCWLogs(byName["Lambda"], byName["CloudWatchLogs"])

	// Wire CloudWatch Logs → Firehose so destinations with
	// CloudWatchLoggingOptions.Enabled deliver failure events to the
	// configured log group/stream, instead of CloudWatchLoggingOptions
	// being validated and stored with no effect.
	wireFirehoseCWLogs(byName["Firehose"], byName["CloudWatchLogs"])

	// Wire CloudWatch Logs → ECS so an awslogs-driver container's log
	// group/stream become discoverable, instead of LogConfiguration being
	// validated, stored, and echoed with no effect (gopherstack-sv5q).
	// Partial: no container output is forwarded yet — ECS's Docker client
	// has no ContainerLogs plumbing.
	wireEcsCWLogs(byName["ECS"], byName["CloudWatchLogs"])

	// Wire Route 53 → Cloud Map so DNS_PUBLIC/DNS_PRIVATE namespaces get a
	// real hosted zone, instead of a synthetic HostedZoneId matching no
	// real route53 zone.
	wireServiceDiscoveryRoute53(byName["ServiceDiscovery"], byName["Route53"])

	// Wire Athena → Glue so a GLUE-type DataCatalog reads real Glue databases/tables
	// instead of Athena's internal simulation.
	wireAthenaGlue(byName["Athena"], byName["Glue"])

	// Wire Athena → S3 so a succeeded query execution's result is actually written
	// to ResultConfiguration.OutputLocation instead of only being stored/echoed.
	// It also wires the s3tablescatalog/<table-bucket> federated catalog to S3 Tables.
	wireAthenaStorage(byName)

	// Wire S3 → Lambda so a function deployed from Code.S3Bucket/S3Key
	// actually starts instead of failing with ErrLambdaUnavailable: S3 code
	// delivery requires S3 integration.
	wireLambdaS3(byName["Lambda"], byName["S3"])

	// Wire S3/CloudWatch Logs/CodeCommit/SSM/Secrets Manager → CodeBuild docker engine,
	// and S3/CloudWatch Logs/SNS → SageMaker container engine.
	wireContainerEngines(byName)

	// Wire ECR → Lambda so Code.ImageUri on an Image package-type
	// CreateFunction/UpdateFunctionCode is validated against real ECR state
	// instead of accepted unconditionally.
	wireLambdaECR(byName["Lambda"], byName["ECR"])

	if cli, ok := appCtx.Config.(*CLI); ok {
		wireLambdaRuntimeEnv(cli, byName)
		wireLambdaEFS(cli, byName)
		wireECSRuntime(cli, byName)
		wireFlinkRoleCredentials(byName)
		wireBatchExec(cli, byName)
		wireEC2IMDS(appCtx.JanitorCtx, cli, byName)
		wireLinkLocal(appCtx.JanitorCtx, cli, byName)
		wireSSMSecrets(cli, byName)
		wireSSMRunCommand(cli, byName)
	}

	// Wire Timestream Query → Timestream Write's shared tag store, so
	// CreateScheduledQuery's Tags reach TagResource/ListTagsForResource --
	// timestreamquery's own RouteMatcher defers those ops to TimestreamWrite
	// (handler.go's writeServiceTagOps), matching real Timestream's single
	// tag store shared across both API surfaces.
	wireTimestreamQueryTags(byName["TimestreamQuery"], byName["TimestreamWrite"])

	// Wire CloudWatch Logs subscription filter delivery to Lambda, Kinesis, and Firehose.
	wireCWLogsSubscriptionFilters(
		appCtx.JanitorCtx,
		byName["CloudWatchLogs"],
		byName["Lambda"],
		byName["Kinesis"],
		byName["Firehose"],
	)

	// Wire Direct Connect → EC2 so DirectConnectGatewayAssociation's
	// GatewayId/VirtualGatewayId are validated against real (mock) EC2
	// VpnGateway/TransitGateway records, and DescribeVirtualGateways proxies
	// EC2's own VpnGateway list instead of maintaining a duplicate store.
	wireDirectConnectEC2(byName["DirectConnect"], byName["EC2"])

	// Wire Network Manager → EC2/DirectConnect so cross-service ARNs
	// (CustomerGatewayArn/TransitGatewayArn/TransitGatewayConnectPeerArn/
	// VpcArn/SubnetArns/VpnConnectionArn/TransitGatewayRouteTableArn/
	// DirectConnectGatewayArn) are validated against real backend state
	// instead of accepted as opaque strings, and StartRouteAnalysis can walk
	// real EC2 Transit Gateway route-table state.
	wireNetworkManager(byName)
	wireSageMakerMonitoredTraffic(byName)

	// Wire ELB (Classic) → EC2/ACM/IAM so ApplySecurityGroupsToLoadBalancer/
	// AttachLoadBalancerToSubnets validate SecurityGroups/Subnets against
	// real EC2 state, and HTTPS/SSL listeners validate SSLCertificateId
	// against real ACM/IAM certificates, instead of accepting any string.
	wireELBCrossService(byName["ELB"], byName["EC2"], byName["ACM"], byName["IAM"])
	wireELBv2CrossService(byName["ELBv2"], byName["EC2"], byName["ACM"], byName["IAM"])

	// Wire EFS → EC2 so CreateMountTarget validates its SubnetId against
	// real EC2 state and enforces the documented "one VPC, one mount target
	// per Availability Zone" placement rule, instead of accepting any subnet
	// ID and deriving a synthetic AZ/VPC that never conflicts.
	wireEFSCrossService(byName["EFS"], byName["EC2"])
}

// wireCWLogsMetricEmitters wires CloudWatch Logs metric filters to emit CloudWatch metrics.
func wireCWLogsMetricEmitters(byName map[string]service.Registerable) {
	wireCWLogsMetricEmitter(byName["CloudWatchLogs"], byName["CloudWatch"])
	wireCWInsightRuleLogs(byName["CloudWatchLogs"], byName["CloudWatch"])
}

func wireSSOAndRedshiftData(byName map[string]service.Registerable) {
	wireSSO(byName)
	wireRedshiftServerlessData(byName)
	wireRedshiftClusterEngines(byName)
	wireBillingExports(byName)
	wireMarketplaceEntitlements(byName)
}

// wireStorageAndSecretsIntegrations wires Firehose delivery, DynamoDB→S3
// import/export, MGN→S3 import, SageMaker→S3 pipeline definitions,
// SecretsManager's Lambda rotation invoker and KMS encryption, and IoT rule
// action dispatch.
func wireStorageAndSecretsIntegrations(byName map[string]service.Registerable) {
	// Wire the shared Azure Storage virtual-hosted listener to Blob/Queue/
	// Table's already-initialized handlers, so it can delegate to them (see
	// services/azurestoragevhost's package doc comment).
	wireAzureStorageVHost(byName["AzureBlob"], byName["AzureQueue"], byName["AzureTable"], byName["AzureStorageVHost"])

	// Wire ARM's Microsoft.ServiceBus resource provider to
	// services/azureservicebus's already-initialized handler.
	wireAzureARMAndEventGrid(byName)

	// Wire CloudWatch → Firehose so a PutMetricStream/CreateMetricStream
	// delivery stream actually receives matched metric data instead of
	// accepting the stream and never delivering anything (gopherstack-vjmc).
	wireCloudWatchFirehose(byName["CloudWatch"], byName["Firehose"])

	// Wire Firehose → S3 and Lambda for actual record delivery and transformation.
	wireFirehoseDelivery(byName["Firehose"], byName["S3"], byName["Lambda"])
	wireFirehoseGlue(byName["Firehose"], byName["Glue"])

	// Wire Firehose → Kinesis so a KinesisStreamAsSource delivery stream actually
	// polls and ingests records instead of accepting the stream and never
	// delivering anything (gopherstack-o4ny).
	wireFirehoseKinesisSource(byName["Firehose"], byName["Kinesis"])

	// Wire Firehose → Redshift Data so a Redshift destination's COPY command
	// actually executes after S3 staging instead of logging a WARN and never
	// running it (gopherstack-lgwb).
	wireFirehoseRedshift(byName["Firehose"], byName["RedshiftData"])

	// Wire Firehose → OpenSearch so domain-ARN destinations index into the in-process store.
	wireFirehoseOpenSearch(byName["Firehose"], byName["OpenSearch"])

	// Wire DynamoDB → S3 so ImportTable reads source objects and
	// ExportTableToPointInTime writes real export data.
	wireDynamoDBS3(byName["DynamoDB"], byName["S3"])

	// Wire DynamoDB → Kinesis so EnableKinesisStreamingDestination's stream
	// actually receives forwarded table mutations instead of accepting the
	// destination and never delivering anything (gopherstack-eouu).
	wireDynamoDBKinesis(byName["DynamoDB"], byName["Kinesis"])
	wireDynamoDBKMS(byName["DynamoDB"], byName["KMS"])
	wireS3TablesIntegrations(byName)
	wireCloudFrontKVSImport(byName["CloudFront"], byName["S3"])
	wireCloudFrontDataPlane(byName)

	// Wire MGN → S3 so StartImport reads its caller-supplied S3 object and
	// actually creates SourceServers.
	wireMGNS3(byName["MGN"], byName["S3"])

	// Wire SageMaker → S3 so CreatePipeline/UpdatePipeline can fetch a
	// PipelineDefinitionS3Location's object as the real pipeline definition.
	wireSageMakerS3(byName["SageMaker"], byName["S3"])

	// Wire Glacier → S3 so a completed Select job writes its real
	// OutputLocation output (job.txt/results/result_manifest.txt) instead of
	// only serving results via GetJobOutput.
	wireGlacierS3(byName["Glacier"], byName["S3"])

	// Wire S3 Control → S3 so PutAccessPointConfigurationForObjectLambda
	// actually reaches GetObject instead of accepting the config and never
	// invoking the Lambda transform (gopherstack-6o0r).
	wireS3ControlObjectLambda(byName["S3Control"], byName["S3"])

	// Wire Lambda invoker → SecretsManager rotation.
	wireSecretsManagerLambda(byName["SecretsManager"], byName["Lambda"])

	// Wire SecretsManager → KMS so secret values are encrypted/decrypted via
	// the real KMS backend instead of stored opaquely.
	wireSecretsManagerKMS(byName["SecretsManager"], byName["KMS"])

	// Route RDS Data API calls for docker-backed Aurora clusters to their real database.
	wireRDSIntegrations(byName)
	wireManagedMasterSecrets(byName)
	wireSubnetLookups(byName)
	wireDirectConnectMacSecSecrets(byName)
	wireMQResourceShares(byName)
	wireEKSIdcApplications(byName)
	wireSSOAndRedshiftData(byName)
	wireMediaStoreDataContainers(byName)
	wireECSAutoScaling(byName)
	wireECSDeploymentHooks(byName)
	wireSWFLambda(byName)
	wireELBv2DataPlane(byName)
	wireWorkMailDirectory(byName)
	wireWAF(byName)
	wireAWSConfigTemplates(byName)
	wireCleanRoomsGlue(byName)

	// Wire IoT rules → SQS/Lambda action dispatch, and broker → IoT Data Plane.
	wireIoTRules(byName["IoT"], byName["IoTDataPlane"], byName["SQS"], byName["Lambda"])
	wireIoTActionTargets(byName)

	// Wire IoT Analytics' RunPipelineActivity lambda/deviceRegistryEnrich/
	// deviceShadowEnrich activities to the real Lambda and IoT backends.
	wireIoTAnalyticsCrossService(byName["IoTAnalytics"], byName["Lambda"], byName["IoT"], byName["IoTDataPlane"])

	// Wire Kinesis Analytics' DiscoverInputSchema to the real Kinesis and S3 backends so it
	// samples real records instead of returning UnableToDetectSchemaException for every
	// well-formed request. Firehose delivery streams stay unreachable as a source (see
	// services/kinesisanalytics/PARITY.md's known gaps).
	wireKinesisAnalyticsCrossService(byName["KinesisAnalytics"], byName["Kinesis"], byName["S3"])
	wireKinesisAnalyticsFirehose(byName["KinesisAnalytics"], byName["Firehose"])

	// Wire AppConfig → AppConfigData so a completed deployment's
	// configuration becomes observable through GetLatestConfiguration polling.
	wireAppConfigDeployments(byName["AppConfig"], byName["AppConfigData"])
	wireAppConfigContent(byName["AppConfig"], byName["SSM"], byName["S3"], byName["SecretsManager"])

	// Wire CloudTrail → S3 so CreateTrail/UpdateTrail validate the configured
	// bucket exists and logging trails actually deliver log files to it,
	// instead of S3BucketName being stored/echoed with no validation and no
	// delivery (gopherstack-g9b4).
	wireCloudTrailS3(byName["CloudTrail"], byName["S3"])

	// Wire Textract/Rekognition → S3 so a Document/Image/Video S3Object that
	// doesn't exist in the wired S3 backend surfaces InvalidS3ObjectException,
	// instead of every request being processed regardless of whether the
	// referenced object exists (gopherstack-eshx).
	wireTextractS3(byName["Textract"], byName["S3"])
	wireOmicsS3(byName["Omics"], byName["S3"])
	wireRekognitionS3(byName["Rekognition"], byName["S3"])

	// Wire Backup → S3 so StartBackupJob validates an S3-typed ResourceArn
	// names a bucket that actually exists, instead of accepting any
	// non-empty ResourceArn regardless of whether it resolves to a real
	// resource (gopherstack-0o0q).
	wireBackupResources(byName)

	// Wire CodePipeline → CodeBuild/Lambda/CodeDeploy so a Build/CodeBuild
	// action's ProjectName, an Invoke/Lambda action's FunctionName, and a
	// Deploy/CodeDeploy action's ApplicationName/DeploymentGroupName
	// actually reach their backend, instead of every non-Approval action
	// being marked Succeeded unconditionally with no cross-service call at
	// all (gopherstack-cb9l).
	wireCodePipelineBackends(byName)
	wireGlueBackends(byName)
}

func wireCodePipelineBackends(byName map[string]service.Registerable) {
	wireCodePipelineCodeBuild(byName["CodePipeline"], byName["CodeBuild"])
	wireCodePipelineLambda(byName["CodePipeline"], byName["Lambda"])
	wireCodePipelineCodeDeploy(byName["CodePipeline"], byName["CodeDeploy"])
	wireCodePipelineS3(byName["CodePipeline"], byName["S3"])
	wireCodePipelineActionBackends(byName)
}

// wireAppConfigDeployments wires the AppConfigData backend as AppConfig's
// DeployedConfigurationPublisher: once a deployment reaches COMPLETE (or a
// StopDeployment AllowRevert restores a prior version), its configuration is
// pushed into AppConfigData so a real StartConfigurationSession +
// GetLatestConfiguration poll observes it. appconfigdatabackend.InMemoryBackend
// satisfies appconfigbackend.DeployedConfigurationPublisher directly (same
// no-adapter pairing as cloudwatch's FirehosePutter/firehose.InMemoryBackend).
func wireAppConfigDeployments(appconfigReg, appconfigdataReg service.Registerable) {
	acH, ok := appconfigReg.(*appconfigbackend.Handler)
	if !ok {
		return
	}

	acdH, ok := appconfigdataReg.(*appconfigdatabackend.Handler)
	if !ok || acdH.Backend == nil {
		return
	}

	acH.SetPublisherResolver(func(region string) appconfigbackend.DeployedConfigurationPublisher {
		return acdH.BackendFor(region)
	})
}

// wireAppSyncAndStreamsIntegrations wires AppSync's Lambda and DynamoDB
// resolvers, AppSync's Cognito/OIDC JWT verification, DynamoDB Streams to the
// DynamoDB backend, and CloudFront KeyValueStore to the CloudFront backend.
func wireAppSyncAndStreamsIntegrations(byName map[string]service.Registerable, sigV4Secret string) {
	// Wire AppSync → Lambda for LAMBDA resolver execution.
	wireAppSyncLambda(byName["AppSync"], byName["Lambda"])

	// Wire AppSync → DynamoDB for AMAZON_DYNAMODB resolver execution.
	wireAppSyncDynamoDB(byName["AppSync"], byName["DynamoDB"])

	// Wire AppSync → Cognito for AMAZON_COGNITO_USER_POOLS/OPENID_CONNECT JWT signature verification.
	wireAppSyncCognito(byName["AppSync"], byName["CognitoIDP"])
	wireAppSyncDataSources(byName)

	wireAppSyncSigV4(byName["AppSync"], sigV4Secret)
	wireLambdaSigV4(byName["Lambda"], sigV4Secret)
	wireAgentCoreAuth(byName, sigV4Secret)

	// Wire DynamoDB Streams → DynamoDB backend so streams share the same in-memory data.
	wireDynamoDBStreams(byName["DynamoDB"], byName["DynamoDBStreams"])
	wireGlueDynamoDB(byName["Glue"], byName["DynamoDB"])

	// Wire CloudFront KeyValueStore → CloudFront backend so the data-plane ops
	// (GetKey/PutKey/DeleteKey/ListKeys/UpdateKeys/DescribeKeyValueStore) act on
	// the same KVS stores the CloudFront control-plane ops manage.
	wireCloudFrontKeyValueStore(byName["CloudFront"], byName["CloudFront KeyValueStore"])
}

// wireSchedulerAndPipesIntegrations wires the Scheduler and Pipes runners
// to the backends they can target.
func wireSchedulerAndPipesIntegrations(byName map[string]service.Registerable) {
	// Wire Scheduler runner → Lambda, SQS, SNS, and StepFunctions backends.
	wireSchedulerRunner(
		byName["Scheduler"],
		byName["Lambda"],
		byName["SQS"],
		byName["SNS"],
		byName["StepFunctions"],
		byName["EventBridge"],
		byName["Kinesis"],
		byName["SageMaker"],
		byName["ECS"],
	)

	// Wire Pipes runner → SQS/Kinesis/DynamoDB Streams (sources), and
	// Lambda/StepFunctions/SNS/SQS/Kinesis/EventBridge/CloudWatchLogs/Firehose
	// (targets + DLQ).
	wirePipesRunner(
		byName["Pipes"],
		byName["SQS"],
		byName["Lambda"],
		byName["StepFunctions"],
		byName["SNS"],
		byName["Kinesis"],
		byName["EventBridge"],
		byName["CloudWatchLogs"],
		byName["Firehose"],
		byName["DynamoDB"],
	)
	wirePipesJobTargets(byName)
	wireSchedulerDeliveryTargets(byName)
}

// wireGovernanceIntegrations wires Resource Groups Tagging API aggregation
// across service backends, IAM→STS validation, and FIS action provider
// registration.
func wireGovernanceIntegrations(byName map[string]service.Registerable, services []service.Registerable) {
	// Wire Resource Groups Tagging API → service backends so GetResources, TagResources, etc.
	// aggregate and mutate tags across all services.
	wireResourceGroupsTagging(byName["ResourceGroupsTaggingAPI"], byName)

	// Wire IAM → STS for ExternalId validation and MaxSessionDuration enforcement.
	wireIAMToSTS(byName["IAM"], byName["STS"])
	wireWorkloadIdentity(byName)
	wireEKSIRSAToSTS(byName["EKS"], byName["STS"])
	wireEKSTokenAuth(byName)
	wireEKSPodIdentity(byName)
	wireCognitoIdentity(byName["CognitoIdentity"], byName["STS"], byName["CognitoIDP"])
	wireVerifiedPermissionsCognito(byName["VerifiedPermissions"], byName["CognitoIDP"])

	// Collect all services implementing FISActionProvider and register them with the FIS backend.
	wireFISActionProviders(byName["FIS"], services)

	// Wire Glue's hybrid resource-policy grants into RAM so a cross-account
	// PutResourcePolicy(EnableHybrid=TRUE) creates a real CREATED_FROM_POLICY resource
	// share, instead of that featureSet state machine being permanently unreachable
	// (gopherstack-kvyy).
	wireGlueRAMPolicyShares(byName["Glue"], byName["RAM"])
}

// registerCloudFormationAndDashboard registers CloudFormation and the
// dashboard, both of which need the full set of already-initialized service
// handlers: CloudFormation to drive stack resources through their real
// backends, and the dashboard to expose them. CloudFormation is registered
// first so its handler is stored before the dashboard, which is
// initialized last, reads it. byName is the pre-CloudFormation lookup built
// before wireCrossServiceDependencies -- used here to wire the one
// direction that depends on CloudFormation existing (Lightsail ->
// CloudFormation), which wireCrossServiceDependencies itself runs too early
// for since CloudFormation isn't registered yet at that point.
func registerCloudFormationAndDashboard(
	appCtx *service.AppContext,
	services []service.Registerable,
	byName map[string]service.Registerable,
) ([]service.Registerable, error) {
	// Init CloudFormation after core handlers are stored so it can access their backends.
	cfnSvc, err := (&cfnbackend.Provider{}).Init(appCtx)
	if err != nil {
		return nil, fmt.Errorf("failed to init CloudFormation: %w", err)
	}

	services = append(services, cfnSvc)

	// Wire Lightsail -> CloudFormation so CreateCloudFormationStack's real
	// cross-service handoff actually creates a stack instead of always
	// falling back to a record-only stub. Must happen here, not in
	// wireStorageAndSecretsIntegrations, because CloudFormation does not
	// exist yet when that runs.
	wireLightsailCloudFormation(byName["Lightsail"], cfnSvc)
	wireServiceCatalogEngine(byName["ServiceCatalog"], cfnSvc)
	wireGlobalAcceleratorCloudFormation(byName["GlobalAccelerator"], cfnSvc)
	wireCodePipelineCloudFormation(byName["CodePipeline"], cfnSvc)
	wireBackupStacks(byName["Backup"], cfnSvc)

	// Wire CloudFormation -> Organizations so SERVICE_MANAGED StackSets can
	// expand DeploymentTargets.OrganizationalUnitIds against the real OU
	// hierarchy instead of rejecting OU-based targets outright.
	wireCloudFormationOrganizations(cfnSvc, byName["Organizations"])
	wireRAMOrganizations(byName["RAM"], byName["Organizations"])
	wireOrganizationsIAM(byName["Organizations"], byName["IAM"])
	wireACMOrganizations(byName)
	wireQuotaAndObservabilityOrganizations(byName)

	wireVPCLatticeEndpoints(byName["VPCLattice"], byName["EC2"])

	if cli, ok := appCtx.Config.(*CLI); ok {
		cli.cloudFormationHandler = cfnSvc
		wireServiceQuotas(cli.EnforceServiceQuotas, serviceByName(services))
	}

	wireResourceExplorer(serviceByName(services))

	// Init dashboard last so it can access all service handlers.
	dashSvc, err := (&dashboard.Provider{}).Init(appCtx)
	if err != nil {
		return nil, fmt.Errorf("failed to init Dashboard: %w", err)
	}
	services = append(services, dashSvc)

	return services, nil
}

// wireFISFaultStore injects the chaos FaultStore into the FIS backend so that
// aws:fis:inject-api-* actions can create and remove fault rules during experiments.
func wireFISFaultStore(fisReg service.Registerable, store *chaos.FaultStore) {
	if fisReg == nil || store == nil {
		return
	}

	// Use type assertion to reach the FIS handler's SetFaultStore method.
	if h, ok := fisReg.(interface {
		SetFaultStore(*chaos.FaultStore)
	}); ok {
		h.SetFaultStore(store)
	}
}

// wireFISActionProviders collects all services implementing service.FISActionProvider
// and registers them with the FIS backend for auto-discovered action execution.
func wireFISActionProviders(fisReg service.Registerable, services []service.Registerable) {
	if fisReg == nil {
		return
	}

	type actionProviderSetter interface {
		SetActionProviders([]service.FISActionProvider)
	}

	setter, ok := fisReg.(actionProviderSetter)
	if !ok {
		return
	}

	var providers []service.FISActionProvider

	for _, svc := range services {
		if p, pOK := svc.(service.FISActionProvider); pOK {
			providers = append(providers, p)
		}
	}

	setter.SetActionProviders(providers)
}

// wireCloudFrontKeyValueStore connects the CloudFront KeyValueStore data-plane
// handler to the CloudFront in-memory backend, mirroring wireDynamoDBStreams
// below: the KVS data-plane ops belong to a separate SDK module/protocol
// (gopherstack-4ara) but act on the same KeyValueStore state CloudFront's own
// control-plane ops (CreateKeyValueStore etc.) manage, so the handler is wired
// directly to CloudFront's backend rather than owning a duplicate store.
func wireCloudFrontKeyValueStore(cfReg, kvsReg service.Registerable) {
	kvsH, ok := kvsReg.(*cfkvsbackend.Handler)
	if !ok {
		return
	}

	cfH, cfOk := cfReg.(*cloudfrontbackend.Handler)
	if !cfOk {
		return
	}

	kvsH.Backend = cfH.Backend
}

// wireDynamoDBStreams connects the DynamoDB Streams handler to the DynamoDB in-memory backend
// so that both services share the same underlying stream state.
func wireDynamoDBStreams(ddbReg, streamsReg service.Registerable) {
	streamsH, ok := streamsReg.(*dynamodbstreamsbackend.Handler)
	if !ok {
		return
	}

	ddbH, ddbOk := ddbReg.(*ddbbackend.DynamoDBHandler)
	if !ddbOk {
		return
	}

	if ddbBk, bkOk := ddbH.Backend.(ddbbackend.StreamsBackend); bkOk {
		streamsH.Streams = ddbBk
	}

	streamsH.DefaultRegion = ddbH.DefaultRegion
}
