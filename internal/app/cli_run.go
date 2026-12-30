package app

import (
	"context"
	"crypto/tls"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	nhpprof "net/http/pprof"
	"os"
	"os/signal"
	"runtime"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/alecthomas/kong"
	"github.com/aws/aws-sdk-go-v2/aws"
	awscfg "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	stssdk "github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/labstack/echo/v5"

	"github.com/blackbirdworks/gopherstack/dashboard"
	"github.com/blackbirdworks/gopherstack/internal/awswire/iam"
	"github.com/blackbirdworks/gopherstack/internal/awswire/kms"
	"github.com/blackbirdworks/gopherstack/internal/awswire/secretsmanager"
	"github.com/blackbirdworks/gopherstack/internal/awswire/sns"
	sqssdk "github.com/blackbirdworks/gopherstack/internal/awswire/sqs"
	ssmsdk "github.com/blackbirdworks/gopherstack/internal/awswire/ssm"
	"github.com/blackbirdworks/gopherstack/internal/routegates"
	"github.com/blackbirdworks/gopherstack/internal/wiring/common"
	wiringstepfunctions "github.com/blackbirdworks/gopherstack/internal/wiring/stepfunctions"
	"github.com/blackbirdworks/gopherstack/pkgs/apptrace"
	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	"github.com/blackbirdworks/gopherstack/pkgs/chaos"
	"github.com/blackbirdworks/gopherstack/pkgs/config"
	"github.com/blackbirdworks/gopherstack/pkgs/devtls"
	gopherDNS "github.com/blackbirdworks/gopherstack/pkgs/dns"
	"github.com/blackbirdworks/gopherstack/pkgs/gcpenforce"
	"github.com/blackbirdworks/gopherstack/pkgs/httputils"
	"github.com/blackbirdworks/gopherstack/pkgs/iampolicystream"
	"github.com/blackbirdworks/gopherstack/pkgs/inithooks"
	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
	"github.com/blackbirdworks/gopherstack/pkgs/logger"
	"github.com/blackbirdworks/gopherstack/pkgs/persistence"
	"github.com/blackbirdworks/gopherstack/pkgs/portalloc"
	"github.com/blackbirdworks/gopherstack/pkgs/regionpeers"
	"github.com/blackbirdworks/gopherstack/pkgs/registryauth"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	"github.com/blackbirdworks/gopherstack/pkgs/telemetry"
	"github.com/blackbirdworks/gopherstack/pkgs/version"
	ddbbackend "github.com/blackbirdworks/gopherstack/services/dynamodb"
	iambackend "github.com/blackbirdworks/gopherstack/services/iam"
	lambdabackend "github.com/blackbirdworks/gopherstack/services/lambda"
	s3backend "github.com/blackbirdworks/gopherstack/services/s3"
)

// Run parses CLI / environment-variable configuration and starts Gopherstack.
// It is called from main() and exits on error.
func Run() {
	var root rootCLI

	applyLocalstackEnv()

	kctx := kong.Parse(
		&root,
		kong.Bind(newLifecycleDeps()),
		kong.Name("gopherstack"),
		kong.Description("In-memory AWS DynamoDB + S3 compatible server."),
	)

	// rootCtx is cancelled when SIGINT/SIGTERM arrives; all subsystems
	// (HTTP server, background workers, DNS server) derive their context
	// from this root so a single signal cleanly unwinds everything.
	rootCtx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)

	var err error
	switch kctx.Command() {
	case "health":
		err = root.Health.Run()
	case "start", "stop", lifecycleCmdStatus, lifecycleCmdLogs, "reset",
		"snapshot save <name>",
		"snapshot load <name>",
		"snapshot list",
		"pod save <name>",
		"pod load <name>",
		"pod list",
		"pod versions <name>",
		"pod delete <name>",
		"pod inspect <name>",
		"replicate", "mcp":
		err = kctx.Run()
	default:
		// Opt-in pprof server for local profiling / PGO data collection.
		// No-op unless GOPHERSTACK_PPROF_ADDR is set; see startPprofServer.
		startPprofServer(buildLogger(root.Serve.LogLevel))
		err = run(rootCtx, root.Serve)
	}

	cancel() // release signal-handler goroutine resources

	if err != nil {
		if code, ok := lifecycleExitCode(err); ok {
			os.Exit(code)
		}

		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}

// applyExplicitOverrides re-applies values from original (parsed from flags/env)
// back onto loaded (merged from persisted config) so that explicit CLI/env settings
// take precedence over persisted values.
// Precedence: defaults < persisted config < env/CLI.
//
// Standard AWS environment variables AWS_DEFAULT_REGION and AWS_REGION are also
// honoured as aliases for the region setting, matching LocalStack and awslocal behaviour.
func applyExplicitOverrides(original, loaded CLI) CLI {
	const defaultAccountID = "000000000000"
	if original.Region != "" && original.Region != defaultRegion {
		loaded.Region = original.Region
	}

	// Also accept the standard AWS SDK region environment variables so that
	// tools using `AWS_DEFAULT_REGION` or `AWS_REGION` work without remapping.
	// AWS_DEFAULT_REGION takes the highest precedence, then AWS_REGION,
	// then the REGION env var / --region flag (already applied above via original.Region).
	if r := os.Getenv("AWS_REGION"); r != "" {
		loaded.Region = r
	}

	if r := os.Getenv("AWS_DEFAULT_REGION"); r != "" {
		loaded.Region = r
	}

	if original.Port != "" && original.Port != defaultPort {
		loaded.Port = original.Port
	}
	if original.AccountID != "" && original.AccountID != defaultAccountID {
		loaded.AccountID = original.AccountID
	}
	if original.AutoPurgeTTL != 0 {
		loaded.AutoPurgeTTL = original.AutoPurgeTTL
	}

	return loaded
}

// setupPortAllocator creates a port allocator from the given range.
// Returns nil when the range is invalid (allocator disabled).
func setupPortAllocator(
	ctx context.Context,
	log *slog.Logger,
	start, end int,
) *portalloc.Allocator {
	alloc, err := portalloc.New(start, end)
	if err != nil {
		log.WarnContext(ctx, "Port allocator disabled (invalid range)", "error", err)

		return nil
	}
	log.InfoContext(
		ctx,
		"Port allocator ready",
		"start",
		start,
		"end",
		end,
		"available",
		alloc.Available(),
	)

	return alloc
}

// reserveFixedServicePorts marks ports bound directly by services outside
// the shared PortAlloc pool as unavailable within that pool, so Acquire
// never hands the same port number to a different caller. A failed
// reservation is logged, not fatal: each service's own bind still fails fast
// on a genuine conflict. CosmosDB's default (8081) is outside the default
// range but a custom range may include it.
func reserveFixedServicePorts(ctx context.Context, log *slog.Logger, alloc *portalloc.Allocator, cli CLI) {
	if alloc == nil {
		return
	}

	for _, f := range fixedServicePorts(cli) {
		if err := alloc.Reserve(f.port, f.key); err != nil {
			log.WarnContext(ctx, "failed to reserve "+f.label+"'s fixed port in the shared pool",
				"port", f.port, "error", err)
		}
	}
}

type fixedServicePort struct {
	label string
	key   string
	port  int
}

// fixedServicePorts is the single table of dedicated service ports.
func fixedServicePorts(cli CLI) []fixedServicePort {
	return []fixedServicePort{
		{"AzureBlob", "azureblob", cli.AzureBlob.Port},
		{"GCPStorage", "gcpstorage", cli.GCPStorage.Port},
		{"GCPPubSub", "gcppubsub", cli.GCPPubSub.Port},
		{"GCPSecretManager", "gcpsecretmanager", cli.GCPSecretManager.Port},
		{"GCPKMS", "gcpkms", cli.GCPKMS.Port},
		{"GCPCloudTasks", "gcpcloudtasks", cli.GCPCloudTasks.Port},
		{"GCPScheduler", "gcpscheduler", cli.GCPScheduler.Port},
		{"GCPRun", "gcprun", cli.GCPRun.Port},
		{"GCPRunIngress", "gcprun-ingress", cli.GCPRun.IngressPort},
		{"GCPFunctions", "gcpfunctions", cli.GCPFunctions.Port},
		{"GCPFunctionsIngress", "gcpfunctions-ingress", cli.GCPFunctions.IngressPort},
		{"GCPBigQuery", "gcpbigquery", cli.GCPBigQuery.Port},
		{"GCPSQL", "gcpsql", cli.GCPSQL.Port},
		{"GCPCloudBuild", "gcpcloudbuild", cli.GCPCloudBuild.Port},
		{"GCPSpanner", "gcpspanner", cli.GCPSpanner.Port},
		{"GCPBigtable", "gcpbigtable", cli.GCPBigtable.Port},
		{"GCPEventarc", "gcpeventarc", cli.GCPEventarc.Port},
		{"GCPWorkflows", "gcpworkflows", cli.GCPWorkflows.Port},
		{"GCPDatastore", "gcpdatastore", cli.GCPDatastore.Port},
		{"GCPDNS", "gcpdns", cli.GCPDNS.Port},
		{"GCPDNSServer", "gcpdns-server", cli.GCPDNS.DNSPort},
		{"GCPCompute", "gcpcompute", cli.GCPCompute.Port},
		{"GCPContainer", "gcpcontainer", cli.GCPContainer.Port},
		{"GCPIdentityToolkit", "gcpidentitytoolkit", cli.GCPIdentityToolkit.Port},
		{"GCPAPIGateway", "gcpapigateway", cli.GCPAPIGateway.Port},
		{"GCPBatch", "gcpbatch", cli.GCPBatch.Port},
		{"GCPResourceManager", "gcpresourcemanager", cli.GCPResourceManager.Port},
		{"GCPLogging", "gcplogging", cli.GCPLogging.Port},
		{"GCPMonitoring", "gcpmonitoring", cli.GCPMonitoring.Port},
		{"GCPRedis", "gcpredis", cli.GCPRedis.Port},
		{"GCPArtifactRegistry", "gcpartifactregistry", cli.GCPArtifactRegistry.Port},
		{"GCPIAM", "gcpiam", cli.GCPIAM.Port},
		{"GCPFirestore", "gcpfirestore", cli.GCPFirestore.Port},
		{"AzureQueue", "azurequeue", cli.AzureQueue.Port},
		{"AzureFile", "azurefile", cli.AzureFile.Port},
		{"AzureMonitor", "azuremonitor", cli.AzureMonitor.Port},
		{"AzureTable", "azuretable", cli.AzureTable.Port},
		{"AzureStorageVHost", "azurestoragevhost", cli.AzureStorageVHost.Port},
		{"CosmosDB", "cosmosdb", cli.CosmosDB.Port},
		{"AzureServiceBus", "azureservicebus", cli.AzureServiceBus.Port},
		{"AzureServiceBusAMQP", "azureservicebus-amqp", cli.AzureServiceBus.AMQPPort},
		{"AzureServiceBusAMQPTLS", "azureservicebus-amqp-tls", cli.AzureServiceBus.AMQPTLSPort},
		{"AzureEventHubs", "azureeventhubs", cli.AzureEventHubs.Port},
		{"AzureEventHubsAMQP", "azureeventhubs-amqp", cli.AzureEventHubs.AMQPPort},
		{"AzureEventHubsAMQPTLS", "azureeventhubs-amqp-tls", cli.AzureEventHubs.AMQPTLSPort},
		{"AzureEventHubsKafka", "azureeventhubs-kafka", cli.AzureEventHubs.KafkaPort},
		{"AzureEventGrid", "azureeventgrid", cli.AzureEventGrid.Port},
		{"AzureAppConfig", "azureappconfig", cli.AzureAppConfig.Port},
		{"AzureSearch", "azuresearch", cli.AzureSearch.Port},
		{"AzureContainerRegistry", "azurecontainerregistry", cli.AzureACR.Port},
		{"AzureFunctions", "azurefunctions", cli.AzureFunctions.Port},
		{"AzureARM", "azurearm", cli.AzureARM.Port},
		{"AzureGraph", "azuregraph", cli.AzureGraph.Port},
		{"AzureKeyVault", "azurekeyvault", cli.AzureKeyVault.Port},
		{"OCIObjectStorage", "ociobjectstorage", cli.OCIObjectStorage.Port},
		{"OCIVault", "ocivault", cli.OCIVault.Port},
		{"OCIStreaming", "ocistreaming", cli.OCIStreaming.Port},
		{"OCIStreamingKafka", "ocistreaming-kafka", cli.OCIStreaming.KafkaPort},
		{"OCIIdentity", "ociidentity", cli.OCIIdentity.Port},
		{"OCIFunctions", "ocifunctions", cli.OCIFunctions.Port},
		{"OCICore", "ocicore", cli.OCICore.Port},
		{"OCILogging", "ocilogging", cli.OCILogging.Port},
		{"OCIMonitoring", "ocimonitoring", cli.OCIMonitoring.Port},
		{"OCIQueue", "ociqueue", cli.OCIQueue.Port},
		{"OCINotifications", "ocinotifications", cli.OCINotifications.Port},
		{"OCIContainerEngine", "ocicontainerengine", cli.OCIContainerEngine.Port},
		{"OCIMySQL", "ocimysql", cli.OCIMySQL.Port},
		{"OCINoSQL", "ocinosql", cli.OCINoSQL.Port},
		{"OCIAPIGateway", "ociapigateway", cli.OCIAPIGateway.Port},
		{"OCIEvents", "ocievents", cli.OCIEvents.Port},
		{"OCILoadBalancer", "ociloadbalancer", cli.OCILoadBalancer.Port},
		{"OCIArtifacts", "ociartifacts", cli.OCIArtifacts.Port},
		{"OCIContainerInstances", "ocicontainerinstances", cli.OCIContainerInstances.Port},
		{"OCIDNS", "ocidns", cli.OCIDNS.Port},
		{"OCIDNSServer", "ocidns-server", cli.OCIDNS.DNSPort},
		{"OCIDatabase", "ocidatabase", cli.OCIDatabase.Port},
		{"OCIFileStorage", "ocifilestorage", cli.OCIFileStorage.Port},
	}
}

// setupPortAllocatorWithReservations builds the shared port allocator and
// reserves any fixed ports services bind directly (see
// reserveFixedServicePorts) before anything else can Acquire from it.
// Extracted from run() to keep both steps as a single statement there.
func setupPortAllocatorWithReservations(ctx context.Context, log *slog.Logger, cli CLI) *portalloc.Allocator {
	alloc := setupPortAllocator(ctx, log, cli.PortRangeStart, cli.PortRangeEnd)
	reserveFixedServicePorts(ctx, log, alloc, cli)

	return alloc
}

// initRuntimeStores creates the stores services read from the CLI during Init.
func initRuntimeStores(cli *CLI) {
	cli.faultStore, cli.localstackInit = chaos.NewFaultStore(), newLocalstackInitState()
	if rules := localstackFaultRules(os.Getenv); len(rules) > 0 {
		cli.faultStore.SetRules(rules)
	}

	cli.iamStream = iampolicystream.New(iampolicystream.DefaultCapacity)
}

func wireEchoServer(
	ctx context.Context,
	e *echo.Echo,
	log *slog.Logger,
	cli *CLI,
	services []service.Registerable,
	tr *transparentRuntime,
) error {
	if err := registryauth.Configure(cli.DockerRegistry); err != nil {
		return err
	}

	if err := cli.initExtensions(log, e); err != nil {
		return err
	}

	if mw := corsMiddleware(cli.CORS); mw != nil {
		e.Pre(mw)
	}

	if cli.Localstack.ResponseHeader {
		e.Pre(localstackResponseHeaderMiddleware)
	}

	if err := setupChaosAndRegistry(e, log, cli, services); err != nil {
		return err
	}

	if tr != nil {
		return tr.serveHTTPS(ctx, e)
	}

	return nil
}

// run starts the server with the given CLI configuration.
// It is separated from Run so it can be exercised in tests without [os.Exit].
func run(ctx context.Context, cli CLI) error {
	log := buildLogger(cli.LogLevel)
	ctx = logger.Save(ctx, log)

	// Take a snapshot of the CLI values as parsed from flags/env so that explicit
	// CLI/env settings take precedence over any persisted config.
	original := cli

	if cli.Persist {
		if err := cli.LoadConfig(); err != nil {
			log.WarnContext(ctx, "Failed to load config", "error", err)
		}
	}

	cli = applyExplicitOverrides(original, cli)
	cli.applyRuntimeConfig(ctx, log)
	ctx = apptrace.WithTracer(ctx, newAppTracer())

	// --- Port allocator ---
	cli.portAlloc = setupPortAllocatorWithReservations(ctx, log, cli)

	// --- Embedded DNS server ---
	tr, dnsSrv, err := startDNSAndTransparent(ctx, &cli)
	if err != nil {
		return err
	}

	inMemMux := http.NewServeMux()
	inMemClient := &dashboard.InMemClient{Handler: inMemMux}

	awsCfgVal, err := buildInternalAWSConfig(ctx, cli.Region, inMemClient)
	if err != nil {
		log.ErrorContext(ctx, "Failed to load AWS config", "error", err)

		return err
	}

	initializeClients(&cli, awsCfgVal, inMemMux)

	janitorCtx, janitorCancel := context.WithCancel(ctx)
	defer janitorCancel() // also passed to shutdownBackends so janitors stop before backends are torn down

	// --- Persistence ---
	persistManager, persistRT, err := initPersistence(ctx, &cli)
	if err != nil {
		return err
	}

	defer persistRT.stop(ctx)

	appCtx := &service.AppContext{
		Logger:         log,
		Config:         &cli,
		JanitorCtx:     janitorCtx,
		JanitorTimeout: cli.JanitorTimeout,
		PortAlloc:      cli.portAlloc,
	}

	// Create the fault store before initialising services so the dashboard can
	// receive it via cli.GetFaultStore() during its Init() call.
	initRuntimeStores(&cli)
	startInitStages(ctx, &cli, log)

	services, err := initializeServices(appCtx)
	if err != nil {
		return err
	}

	setupPersistence(ctx, persistManager, services, cli.Persist, cli.Region)

	if dnsSrv != nil {
		wireDNSRegistrars(&cli, dnsSrv)
	}

	e := buildEchoServer(ctx, log, persistManager, services, cli)

	if wireErr := wireEchoServer(ctx, e, log, &cli, services, tr); wireErr != nil {
		return wireErr
	}

	startBackgroundWorkers(janitorCtx, services)

	launchPurgeWorker(janitorCtx, ctx, log, &cli, services)

	inMemMux.Handle("/", e)

	if cli.Demo {
		loadDemoData(ctx, &cli)
	}

	runStartupHooks(ctx, &cli, log)
	// cli.shutdownDeadline is set once, when ctx is first observed as done,
	// and shared by every teardown stage below (HTTP shutdown, Lambda close,
	// service shutdown) so the whole sequence honors ONE shutdownTimeout
	// budget rather than each stage restarting its own clock and stacking
	// to a multiple of shutdownTimeout.
	defer shutdownBackends(janitorCancel, cli.lambdaHandler, services, &cli.shutdownDeadline)
	defer cli.stopExtensions(ctx)

	cli.startExtensions(ctx)

	return serveAll(ctx, &cli, e, log)
}

// tlsSettings carries the resolved TLS configuration for the listener.
type tlsSettings struct {
	// certFile / keyFile point to PEM files; when both empty (and enabled), a
	// self-signed certificate is generated in-memory on startup.
	certFile string
	keyFile  string
	// enabled is true when the server should serve HTTPS.
	enabled bool
}

// tlsConfigFromCLI derives the TLS listener settings from CLI flags. TLS is
// enabled when --tls is set or when an explicit cert/key pair is supplied.
func tlsConfigFromCLI(cli *CLI) tlsSettings {
	enabled := cli.TLS || (cli.TLSCertFile != "" && cli.TLSKeyFile != "")

	return tlsSettings{
		enabled:  enabled,
		certFile: cli.TLSCertFile,
		keyFile:  cli.TLSKeyFile,
	}
}

// runInitHooks runs init scripts after all services are ready, if any are configured.
func runInitHooks(ctx context.Context, cli *CLI, log *slog.Logger) {
	if len(cli.InitScripts) == 0 {
		return
	}

	runner := inithooks.New(cli.InitScripts, cli.InitScriptTimeout, log)
	cli.localstackInit.record(runner.Run(ctx))
}

// createS3InitBuckets creates S3 buckets listed in cli.S3InitBuckets on startup.
// Bucket names may be passed individually (--s3-bucket name) or as a comma-separated
// list (S3_BUCKETS=a,b,c), matching the awslocal convention of `awslocal s3 mb s3://name`.
// Errors are logged but do not abort server startup.
func createS3InitBuckets(ctx context.Context, cli *CLI, log *slog.Logger) {
	if len(cli.S3InitBuckets) == 0 {
		return
	}

	// Flatten comma-separated entries that may come from the S3_BUCKETS env var.
	var buckets []string

	for _, entry := range cli.S3InitBuckets {
		for name := range strings.SplitSeq(entry, ",") {
			if trimmed := strings.TrimSpace(name); trimmed != "" {
				buckets = append(buckets, trimmed)
			}
		}
	}

	for _, bucket := range buckets {
		if _, err := cli.s3Client.CreateBucket(ctx, &s3.CreateBucketInput{
			Bucket: aws.String(bucket),
		}); err != nil {
			log.WarnContext(ctx, "Failed to create init S3 bucket", "bucket", bucket, "error", err)
		} else {
			log.InfoContext(ctx, "Created S3 bucket on startup", "bucket", bucket)
		}
	}
}

// buildInternalAWSConfig constructs an [aws.Config] for the server's own SDK clients.
// AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY are used when set, so that tooling that
// configures these standard env vars (e.g. awslocal) works without credential remapping.
// The server never validates incoming credentials, so the exact values do not matter.
func buildInternalAWSConfig(
	ctx context.Context,
	region string,
	httpClient awscfg.HTTPClient,
) (aws.Config, error) {
	keyID := os.Getenv("AWS_ACCESS_KEY_ID")
	secret := os.Getenv("AWS_SECRET_ACCESS_KEY")

	if keyID == "" {
		keyID = "dummy"
	}

	if secret == "" {
		secret = "dummy"
	}

	return awscfg.LoadDefaultConfig(
		ctx,
		awscfg.WithRegion(region),
		awscfg.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(keyID, secret, "")),
		awscfg.WithHTTPClient(httpClient),
	)
}

// lambdaCloseFn returns a cleanup function that shuts down the Lambda backend's
// function URL servers and runtime API servers, or nil if the handler is not a Lambda backend.
// deadline bounds the close call; it is shared with the other shutdown stages
// so the whole sequence stays within one overall shutdownTimeout budget.
func lambdaCloseFn(lambdaReg service.Registerable, deadline time.Time) func() {
	lambdaH, lambdaOk := lambdaReg.(*lambdabackend.Handler)
	if !lambdaOk {
		return nil
	}

	lambdaBk, bkOk := lambdaH.Backend.(*lambdabackend.InMemoryBackend)
	if !bkOk {
		return nil
	}

	return func() {
		ctx, cancel := context.WithDeadline(context.Background(), deadline)
		defer cancel()
		lambdaH.CloseRegions(ctx)
		lambdaBk.Close(ctx)
	}
}

// shutdownBackends cancels background workers, shuts down the Lambda backend,
// and then shuts down every service that implements service.Shutdowner. It is
// called via defer after the HTTP server has stopped accepting requests.
// janitorCancel is called first so that janitor goroutines stop before the
// backends they access are torn down.
//
// shutdownDeadline points at the deadline startServer computes when ctx is
// first observed as done; reusing it here (rather than starting a fresh
// shutdownTimeout window) keeps the whole teardown sequence bounded by one
// shutdownTimeout instead of stacking a separate one per stage. A zero value
// means the HTTP server never got a chance to observe cancellation (e.g. it
// failed to bind), so there is nothing to share a clock with.
func shutdownBackends(
	janitorCancel context.CancelFunc,
	lambdaHandler service.Registerable,
	services []service.Registerable,
	shutdownDeadline *time.Time,
) {
	// Stop janitor workers before closing backends they may still be accessing.
	janitorCancel()

	deadline := *shutdownDeadline
	if deadline.IsZero() {
		deadline = time.Now().Add(shutdownTimeout)
	}

	if closeFn := lambdaCloseFn(lambdaHandler, deadline); closeFn != nil {
		closeFn()
	}

	shutCtx, shutCancel := context.WithDeadline(context.Background(), deadline)
	defer shutCancel()

	shutdownServices(shutCtx, services)
}

// wireDNSRegistrars connects DNS-aware backends to the embedded DNS server.
func wireDNSRegistrars(cli *CLI, dnsSrv *gopherDNS.Server) {
	wireLambdaDNS(cli.lambdaHandler, dnsSrv)
	wireRoute53DNS(cli.route53Handler, dnsSrv)
	wireRDSDNS(cli.rdsHandler, dnsSrv)
	wireRedshiftDNS(cli.redshiftHandler, dnsSrv)
	wireElasticsearchDNS(cli.elasticsearchHandler, dnsSrv)
	wireOpenSearchDNS(cli.openSearchHandler, dnsSrv)
	wireElastiCacheDNS(cli.elasticacheHandler, dnsSrv)
	wireEC2DNS(cli.ec2Handler, dnsSrv)
	wireServiceDiscoveryDNS(cli.servicediscoveryHandler, dnsSrv)
	wireRoute53ResolverDNS(cli.route53resolverHandler, dnsSrv)
	wireRoute53ResolverQueryLogs(cli.route53resolverHandler, cli.s3Handler, cli.firehoseHandler)
}

func bodyLimiters(services []service.Registerable) []httputils.BodyLimiter {
	var out []httputils.BodyLimiter

	for _, svc := range services {
		if l, ok := svc.(httputils.BodyLimiter); ok {
			out = append(out, l)
		}
	}

	return out
}

// buildEchoServer creates and configures the Echo HTTP server.
func buildEchoServer(
	ctx context.Context,
	log *slog.Logger,
	persistManager *persistence.Manager,
	services []service.Registerable,
	cli CLI,
) *echo.Echo {
	e := echo.New()
	e.Use(panicRecoveryMiddleware())
	e.Use(httputils.RequestIDMiddleware())
	e.Use(logger.APIConsoleMiddleware())
	e.Use(telemetry.MemoryStatsMiddleware)
	registerAppInspector(ctx, e)
	e.Pre(logger.EchoMiddleware(log))
	e.Pre(awsMetaMiddleware(cli.Region, cli.AccountID))
	e.Pre(partitionStrictMiddleware())

	// Optional, opt-in SigV4 signature validation. Off by default so existing
	// clients (which sign with dummy creds) are not rejected.
	if cli.ValidateSigV4 {
		log.InfoContext(ctx, "SigV4 request-signature validation ENABLED")
		e.Use(httputils.NewSigV4Validator(cli.SigV4Secret).
			WithBodyLimiters(bodyLimiters(services)...).EchoMiddleware())
	}

	e.HTTPErrorHandler = buildHTTPErrorHandler()
	e.GET("/favicon.ico", func(c *echo.Context) error {
		return c.Redirect(http.StatusFound, "/dashboard/static/favicon.png")
	})
	e.GET("/_gopherstack/health", buildHealthHandler(cli.enabledServices(services), cli.disabledServiceNames(services)))
	e.GET("/_localstack/health", buildLocalstackHealthHandler(cli.enabledServices(services)))
	e.GET("/_aws/health", buildLocalstackHealthHandler(cli.enabledServices(services)))
	registerLocalstackInternalEndpoints(e, &cli, services)
	e.GET("/_localstack/info", buildLocalstackInfoHandler())
	e.POST("/_gopherstack/reset", buildResetHandler(services))
	e.GET(logger.RequestsEndpointPath, buildRequestsHandler(logger.GlobalRingBuffer))
	registerLocalstackDevEndpoints(e, services)
	registerECSTaskEndpoints(e, services)
	registerCredentialEndpoints(e, services)
	registerIAMPolicyStreamEndpoints(e, cli.IAMPolicyStream())
	registerEC2IMDSEndpoints(e, services)
	registerSSOEndpoints(e, services)
	registerEC2NetworkEndpoints(e, services)
	registerEKSEndpoints(e, services)
	registerTranscribeEndpoints(e, services)
	registerPricingEndpoints(e, services)
	e.POST("/_gopherstack/snapshot", buildSnapshotHandler(persistManager))
	e.POST("/_gopherstack/load", buildLoadHandler(persistManager))
	if cli.Persist {
		e.POST("/_gopherstack/persist/save", buildPersistSaveHandler(persistManager))
		e.POST("/_gopherstack/persist/load", buildPersistLoadHandler(persistManager))
	}

	registerPodEndpoints(ctx, log, e, cli.Pods, cli.resolvedDataDir(), persistManager, services)
	registerReplicateEndpoints(ctx, e)
	registerMCPEndpoint(ctx, log, e, cli.MCP)

	registerWebsiteRoutes(e, services)

	if cli.Persist {
		e.Use(persistenceMiddleware(persistManager, services))
	}

	return e
}

// buildHTTPErrorHandler returns an Echo error handler that logs 5xx errors via
// slog and writes the standard JSON error response.
//
// Status comes from echo.StatusCode(err), not a type-assert to *echo.HTTPError:
// echo v5's own ErrNotFound/ErrMethodNotAllowed/etc are a different unexported
// *httpError type that only satisfies the HTTPStatusCoder interface, so the old
// assert missed them and reported every unmatched route (e.g. GET /favicon.ico)
// as a 500 instead of its real 404.
func buildHTTPErrorHandler() func(*echo.Context, error) {
	return func(c *echo.Context, err error) {
		code := echo.StatusCode(err)
		if code == 0 {
			code = http.StatusInternalServerError
		}

		message := err.Error()

		if httpErr, ok := errors.AsType[*echo.HTTPError](err); ok {
			message = httpErr.Message
		}

		if code >= http.StatusInternalServerError {
			logger.Load(c.Request().Context()).ErrorContext(
				c.Request().Context(), "HTTP error",
				"status", code,
				"error", message,
				"path", c.Request().URL.Path,
				"method", c.Request().Method,
			)
		}

		if resp, _ := echo.UnwrapResponse(c.Response()); resp == nil || !resp.Committed {
			_ = c.JSON(code, map[string]any{common.KeyMessageField: message})
		}
	}
}

// buildHealthHandler returns the /_gopherstack/health handler. It reports service
// names and runtime memory/goroutine stats.
func buildHealthHandler(services []service.Registerable, disabled []string) echo.HandlerFunc {
	started := time.Now()

	return func(c *echo.Context) error {
		names := make([]string, 0, len(services))
		for _, svc := range services {
			names = append(names, svc.Name())
		}

		sort.Strings(names)

		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)

		return c.JSON(http.StatusOK, healthResponse{
			Status:     "ok",
			Version:    version.Get(),
			Services:   names,
			Disabled:   disabled,
			UptimeSecs: int64(time.Since(started).Seconds()),
			Goroutines: runtime.NumGoroutine(),
			HeapAllocB: ms.HeapAlloc,
			HeapInuseB: ms.HeapInuse,
			NumGC:      ms.NumGC,
		})
	}
}

// buildResetHandler returns the /_gopherstack/reset handler that clears all
// in-memory state for every service that supports it.
func buildResetHandler(services []service.Registerable) echo.HandlerFunc {
	return func(c *echo.Context) error {
		reset := 0
		reqService := c.QueryParam("service")

		for _, svc := range services {
			if r, ok := svc.(service.Resettable); ok {
				if reqService != "" && !strings.EqualFold(reqService, svc.Name()) {
					continue
				}
				r.Reset()
				reset++
			}
		}

		return c.JSON(http.StatusOK, map[string]any{
			"status":               "ok",
			"reset":                reset,
			common.KeyMessageField: fmt.Sprintf("reset %d service(s)", reset),
		})
	}
}

// snapshotBundle is the JSON envelope returned by POST /_gopherstack/snapshot
// and accepted by POST /_gopherstack/load.
//
// Each value in Services is a raw JSON blob produced by the service's
// Snapshot() method, embedded verbatim so that round-trips are lossless and the
// payload stays human-readable without an extra base64 layer.
type snapshotBundle struct {
	// Services maps each registered service name to its raw JSON snapshot.
	Services map[string]jsontext.Value `json:"services"`
	// Format is a fixed version tag; currently "gopherstack-snapshot/v1".
	Format string `json:"format"`
}

// snapshotResponse is the JSON body returned by POST /_gopherstack/snapshot.
type snapshotResponse struct {
	snapshotBundle
	Status string `json:"status"`
	// Exported is the number of services whose snapshots were included.
	Exported int `json:"exported"`
}

// loadResponse is the JSON body returned by POST /_gopherstack/load.
type loadResponse struct {
	Status  string `json:"status"`
	Message string `json:"message"`
	// Loaded is the number of services successfully restored.
	Loaded int `json:"loaded"`
}

// snapshotBundleFormat is the format identifier embedded in every snapshot bundle.
const snapshotBundleFormat = "gopherstack-snapshot/v1"

// buildSnapshotHandler returns the POST /_gopherstack/snapshot handler.
//
// It calls ExportAll on the persistence manager to collect the current
// in-memory state of every registered service, wraps the snapshots in a
// snapshotBundle envelope, and returns it as the response body. The caller
// can store the blob and later replay it via POST /_gopherstack/load to
// restore state (Cloud-Pods style).
//
// The handler does not write to the underlying Store; if the caller also
// wants on-disk persistence they should use --persist/--data-dir together
// with the debounced auto-snapshot that fires after every mutation.
func buildSnapshotHandler(m *persistence.Manager) echo.HandlerFunc {
	return func(c *echo.Context) error {
		raw := m.ExportAll()

		services := make(map[string]jsontext.Value, len(raw))
		for name, data := range raw {
			services[name] = jsontext.Value(data)
		}

		resp := snapshotResponse{
			Format:   snapshotBundleFormat,
			Services: services,
			Exported: len(services),
			Status:   "ok",
		}

		return c.JSON(http.StatusOK, resp)
	}
}

// buildLoadHandler returns the POST /_gopherstack/load handler.
//
// It reads a snapshotBundle from the request body and restores each service's
// state by calling ImportAll on the persistence manager. Services present in
// the bundle but not registered with the manager are warned and skipped.
// Returns 400 for malformed input and 500 if any restore fails.
func buildLoadHandler(m *persistence.Manager) echo.HandlerFunc {
	return func(c *echo.Context) error {
		var bundle snapshotBundle

		if err := json.UnmarshalDecode(jsontext.NewDecoder(c.Request().Body), &bundle, jsonx.V1()); err != nil {
			return echo.NewHTTPError(http.StatusBadRequest,
				fmt.Sprintf("invalid snapshot bundle: %s", err.Error()))
		}

		snapshots := make(map[string][]byte, len(bundle.Services))
		for name, raw := range bundle.Services {
			snapshots[name] = []byte(raw)
		}

		ctx := c.Request().Context()

		if err := m.ImportAll(ctx, snapshots); err != nil {
			return echo.NewHTTPError(http.StatusInternalServerError,
				fmt.Sprintf("restore failed: %s", err.Error()))
		}

		resp := loadResponse{
			Status:  "ok",
			Loaded:  len(snapshots),
			Message: fmt.Sprintf("restored %d service(s)", len(snapshots)),
		}

		return c.JSON(http.StatusOK, resp)
	}
}

// registerWebsiteRoutes registers the S3 website-serving routes on e.
// It finds the S3 handler from the registered services list.
func registerWebsiteRoutes(e *echo.Echo, services []service.Registerable) {
	for _, svc := range services {
		s3H, ok := svc.(*s3backend.S3Handler)
		if !ok {
			continue
		}

		e.GET("/_gopherstack/website/:bucket/*", s3H.ServeWebsite)
		e.GET("/_gopherstack/website/:bucket", func(c *echo.Context) error {
			bucket := c.Param("bucket")

			return c.Redirect(http.StatusMovedPermanently, "/_gopherstack/website/"+bucket+"/")
		})

		break
	}
}

// initializeClients configures the AWS SDK clients for DynamoDB, S3, SSM, and STS.
func initializeClients(cli *CLI, awsCfg aws.Config, handler http.Handler) {
	cli.ddbClient = dynamodb.NewFromConfig(
		awsCfg,
		func(o *dynamodb.Options) {
			o.BaseEndpoint = aws.String("http://local")
		},
	)
	cli.s3Client = s3.NewFromConfig(
		awsCfg,
		func(o *s3.Options) {
			o.UsePathStyle = true
			o.BaseEndpoint = aws.String("http://local")
		},
	)
	cli.ssmClient = ssmsdk.NewFromConfig(
		awsCfg,
		func(o *ssmsdk.Options) {
			o.BaseEndpoint = aws.String("http://local")
		},
	)
	cli.stsClient = stssdk.NewFromConfig(
		awsCfg,
		func(o *stssdk.Options) {
			o.BaseEndpoint = aws.String("http://local")
		},
	)
	cli.sqsClient = sqssdk.NewFromConfig(
		awsCfg,
		func(o *sqssdk.Options) {
			o.BaseEndpoint = aws.String("http://local")
		},
	)
	cli.snsClient = sns.NewFromConfig(
		awsCfg,
		func(o *sns.Options) {
			o.BaseEndpoint = aws.String("http://local")
		},
	)
	cli.iamClient = iam.NewFromConfig(
		awsCfg,
		func(o *iam.Options) {
			o.BaseEndpoint = aws.String("http://local")
		},
	)
	cli.kmsClient = kms.NewFromConfig(
		awsCfg,
		func(o *kms.Options) {
			o.BaseEndpoint = aws.String("http://local")
		},
	)
	cli.secretsManagerClient = secretsmanager.NewFromConfig(
		awsCfg,
		func(o *secretsmanager.Options) {
			o.BaseEndpoint = aws.String("http://local")
		},
	)
	cli.demoCallers = newDemoCallers(handler, awsCfg)
}

// startPurgeWorker runs the auto-purge ticker loop.
// It calls Purge on every service.Purgeable with a per-service timeout context
// so a slow or deadlocked backend cannot stall the entire purge cycle.
// startPurgeWorker periodically checks for and deletes resources older than the configured TTL.
// It dynamically reads the TTL from the global configuration, allowing runtime updates.
func startPurgeWorker(
	ctx context.Context,
	gcfg *config.GlobalConfig,
	svcs []service.Registerable,
) {
	// Tag this background routine so its records are attributable (worker=purge-worker).
	ctx = logger.WithWorker(ctx, "purge", "worker")
	log := logger.Load(ctx)

	const (
		purgeTimeout  = 30 * time.Second
		checkInterval = 10 * time.Second
	)

	ticker := time.NewTicker(checkInterval)
	defer ticker.Stop()

	var lastPurgeAt time.Time

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			ttl := gcfg.GetAutoPurgeTTL()
			if ttl <= 0 {
				continue
			}

			// Avoid purging too frequently if the interval is short.
			// Only purge if at least 'ttl' has passed since the last start,
			// or if we've never purged.
			if !lastPurgeAt.IsZero() && time.Since(lastPurgeAt) < ttl {
				continue
			}

			lastPurgeAt = time.Now().UTC()
			cutoff := lastPurgeAt.Add(-ttl)
			log.InfoContext(ctx, "running automatic service purge", "ttl", ttl, "cutoff", cutoff)
			purgeAllServices(ctx, log, svcs, cutoff, purgeTimeout)
		}
	}
}

// purgeAllServices calls Purge on each Purgeable service with a timeout context.
func purgeAllServices(
	ctx context.Context,
	log *slog.Logger,
	svcs []service.Registerable,
	cutoff time.Time,
	timeout time.Duration,
) {
	const goroutineGracePeriod = 5 * time.Second

	for _, svc := range svcs {
		p, ok := svc.(service.Purgeable)
		if !ok {
			continue
		}
		purgeCtx, cancel := context.WithTimeout(ctx, timeout)
		done := make(chan struct{})
		go func() {
			defer close(done)
			p.Purge(purgeCtx, cutoff)
		}()
		select {
		case <-done:
			cancel()
		case <-purgeCtx.Done():
			cancel()
			if ctx.Err() == nil {
				log.WarnContext(ctx, "purge timed out", "service", svc.Name(), "timeout", timeout)
			}
			// Drain the goroutine with a grace period so it does not accumulate
			// across repeated purge cycles.
			graceTimer := time.NewTimer(goroutineGracePeriod)
			select {
			case <-done:
				graceTimer.Stop()
			case <-graceTimer.C:
				log.WarnContext(ctx, "purge goroutine did not exit after grace period",
					"service", svc.Name())
			}
		}
	}
}

// startBackgroundWorkers starts all background workers from services.
func startBackgroundWorkers(ctx context.Context, services []service.Registerable) {
	log := logger.Load(ctx)
	ctx = gcpenforce.WithGateFrom(ctx, services)

	for _, svc := range services {
		if worker, ok := svc.(service.BackgroundWorker); ok {
			// Tag the worker's context so every record it emits is attributable
			// (service=<name> worker=<name>-worker). Workers that run finer-grained
			// jobs may further refine this with logger.WithWorker at their entry.
			wctx := logger.WithWorker(ctx, svc.Name(), "worker")
			if workerErr := worker.StartWorker(wctx); workerErr != nil {
				log.ErrorContext(wctx, "failed to start background worker", "error", workerErr)
			}
		}
	}
}

// shutdownServices calls Shutdown on every service that implements service.Shutdowner.
// All shutdowns run concurrently. shutdownServices blocks until all complete or ctx
// expires (whichever comes first), logging a warning if the deadline is exceeded.
func shutdownServices(ctx context.Context, services []service.Registerable) {
	log := logger.Load(ctx)

	var wg sync.WaitGroup

	for _, svc := range services {
		if s, ok := svc.(service.Shutdowner); ok {
			wg.Go(func() {
				log.InfoContext(ctx, "shutting down service", "service", svc.Name())
				s.Shutdown(ctx)
			})
		}
	}

	done := make(chan struct{})

	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-ctx.Done():
		log.WarnContext(
			ctx,
			"service shutdown timed out; some background goroutines may still be running",
		)
	}
}

// startPprofServer starts an opt-in pprof HTTP server for local profiling and
// Profile-Guided Optimization (PGO) data collection. It is OFF by default and
// only starts when GOPHERSTACK_PPROF_ADDR is set to a non-empty address
// (e.g. "localhost:6060"). The pprof handlers are served on a dedicated
// *http.Server bound to a private *http.ServeMux, deliberately separate from
// the main application echo server on cli.Port: pprof endpoints expose
// process internals (stack traces, heap dumps, CPU profiles) that must never
// be reachable on the primary port, and must never be registered on
// http.DefaultServeMux (which could leak them into any other package that
// mounts it). This is intended for local development / profiling only and
// should not be enabled in shared or production-like environments.
func startPprofServer(log *slog.Logger) {
	addr := os.Getenv("GOPHERSTACK_PPROF_ADDR")
	if addr == "" {
		return
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", nhpprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", nhpprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", nhpprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", nhpprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", nhpprof.Trace)

	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: defaultReadHeaderTimeout,
	}

	log.Info("pprof profiling enabled", "addr", addr)

	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Warn("pprof server stopped", "error", err)
		}
	}()
}

// shutdownDeadlineOut, if non-nil, receives the wall-clock deadline computed
// for the graceful-shutdown wait as soon as ctx is observed done. The caller's
// later teardown stages (see shutdownBackends) reuse that same deadline so
// the whole shutdown sequence shares one shutdownTimeout budget instead of
// each stage getting its own fresh window.
func startServer(
	ctx context.Context,
	port string,
	e *echo.Echo,
	tlsCfg tlsSettings,
	shutdownDeadlineOut *time.Time,
) error {
	log := logger.Load(ctx)

	port = normalizeListenAddr(port)

	scheme := "http"
	if tlsCfg.enabled {
		scheme = "https"
	}

	log.InfoContext(ctx, "Starting Gopherstack (DynamoDB + S3)", "port", port, "scheme", scheme)
	disp := listenPortSuffix(port)
	log.InfoContext(ctx, "  DynamoDB endpoint", "url", scheme+"://localhost"+disp)
	log.InfoContext(ctx, "  S3 endpoint      ", "url", scheme+"://localhost"+disp+" (path-style)")
	log.InfoContext(ctx, "  Dashboard        ", "url", scheme+"://localhost"+disp+"/dashboard")

	server := &http.Server{
		Addr:    port,
		Handler: e,
		// Protocols set below; under TLS we omit the unencrypted-h2 setting so
		// the standard h2 ALPN negotiation applies.
		ReadTimeout:       defaultTimeout,
		ReadHeaderTimeout: defaultReadHeaderTimeout, // Security best practice
		// WriteTimeout intentionally 0: long-lived ConnectRPC streams
		// (StreamConsole, StreamMetrics) must outlive the per-request budget.
		// The default 30s WriteTimeout cut the metrics stream mid-frame after
		// ~30s, surfacing as ERR_INCOMPLETE_CHUNK in the browser. Slow-write
		// attacks are mitigated by ReadHeaderTimeout above; for an in-memory
		// dev simulator this is an acceptable trade-off.
		WriteTimeout: 0,
		IdleTimeout:  defaultTimeout,
	}

	if !tlsCfg.enabled {
		protocols := new(http.Protocols)
		protocols.SetHTTP1(true)
		protocols.SetUnencryptedHTTP2(true)
		server.Protocols = protocols
	}

	errChan := make(chan error, 1)
	go func() {
		if err := serveHTTP(server, tlsCfg); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errChan <- err
		}
	}()

	select {
	case <-ctx.Done():
		log.InfoContext(ctx, "Shutting down server...")
		deadline := time.Now().Add(shutdownTimeout)
		if shutdownDeadlineOut != nil {
			*shutdownDeadlineOut = deadline
		}
		shutdownCtx, cancel := context.WithDeadline(context.Background(), deadline)
		defer cancel()

		if err := server.Shutdown(shutdownCtx); err != nil {
			log.ErrorContext(ctx, "Server shutdown failed", "error", err)

			return err
		}

		return nil
	case err := <-errChan:
		log.ErrorContext(ctx, "Failed to start server", "error", err)

		return err
	}
}

// serveHTTP starts the server, choosing HTTP, file-based TLS, or self-signed TLS
// based on tlsCfg. It blocks until the server stops.
func serveHTTP(server *http.Server, tlsCfg tlsSettings) error {
	if !tlsCfg.enabled {
		return server.ListenAndServe()
	}

	if tlsCfg.certFile != "" && tlsCfg.keyFile != "" {
		return server.ListenAndServeTLS(tlsCfg.certFile, tlsCfg.keyFile)
	}

	// No cert supplied: generate a self-signed certificate in memory.
	cert, err := devtls.GenerateSelfSignedCert()
	if err != nil {
		return fmt.Errorf("generate self-signed certificate: %w", err)
	}

	server.TLSConfig = &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	}

	// Empty cert/key paths => server uses TLSConfig.Certificates.
	return server.ListenAndServeTLS("", "")
}

// buildLogger converts the CLI log-level string to a [slog.Logger].
func buildLogger(level string) *slog.Logger {
	var slogLevel slog.Level

	switch strings.ToLower(strings.TrimSpace(level)) {
	case logLevelDebug:
		slogLevel = slog.LevelDebug
	case levelWarn:
		slogLevel = slog.LevelWarn
	case levelError:
		slogLevel = slog.LevelError
	default:
		slogLevel = slog.LevelInfo
	}

	return logger.NewLogger(slogLevel)
}

// healthResponse is the JSON body returned by the health endpoint.
type healthResponse struct {
	// Status is always "ok" when the server is running.
	Status string `json:"status"`
	// Version is the build-time version of Gopherstack.
	Version string `json:"version"`
	// Services lists all registered mock AWS services.
	Services []string `json:"services"`
	// Disabled lists services turned off via --services / --disable-services.
	Disabled []string `json:"disabled,omitempty"`
	// UptimeSecs is the seconds since the health handler was built (server start).
	UptimeSecs int64 `json:"uptime_seconds"`
	// Goroutines is the current number of live goroutines (runtime.NumGoroutine).
	// A sustained upward trend indicates a goroutine leak.
	Goroutines int `json:"goroutines"`
	// HeapAllocB is the number of heap bytes currently allocated (runtime.MemStats.HeapAlloc).
	HeapAllocB uint64 `json:"heap_alloc_bytes"`
	// HeapInuseB is the number of heap bytes in use (runtime.MemStats.HeapInuse).
	HeapInuseB uint64 `json:"heap_inuse_bytes"`
	// NumGC is the total number of completed GC cycles (runtime.MemStats.NumGC).
	NumGC uint32 `json:"num_gc"`
}

// localstackHealthResponse is the JSON body returned by LocalStack-compatible health endpoints.
type localstackHealthResponse struct {
	Services map[string]string `json:"services"`
	Version  string            `json:"version"`
	Edition  string            `json:"edition"`
}

func buildLocalstackHealthHandler(services []service.Registerable) echo.HandlerFunc {
	return func(c *echo.Context) error {
		svcMap := make(map[string]string, len(services))
		for _, svc := range services {
			svcMap[strings.ToLower(svc.Name())] = "available"
		}

		return c.JSON(http.StatusOK, localstackHealthResponse{
			Services: svcMap,
			Version:  version.Get(),
			Edition:  editionCommunity,
		})
	}
}

type localstackInfoResponse struct {
	Version   string `json:"version"`
	Edition   string `json:"edition"`
	SessionID string `json:"session_id"`
	IsAuth    bool   `json:"is_auth"`
}

func buildLocalstackInfoHandler() echo.HandlerFunc {
	return func(c *echo.Context) error {
		return c.JSON(http.StatusOK, localstackInfoResponse{
			Version:   version.Get(),
			Edition:   editionCommunity,
			IsAuth:    false,
			SessionID: "00000000-0000-0000-0000-000000000000",
		})
	}
}

func setupChaosAndRegistry(
	e *echo.Echo,
	log *slog.Logger,
	cli *CLI,
	services []service.Registerable,
) error {
	faultStore := cli.faultStore
	chaosGroup := e.Group("/_gopherstack/chaos")
	wireFISFaultStore(cli.fisHandler, faultStore)
	wireDynamoDBFaultStore(services, faultStore)

	wireSimulatorSCPs(cli.IAMEnforceSCPs, services)

	registry, err := setupRegistry(
		e,
		log,
		services,
		cli.LatencyMs,
		cli.EnforceIAM,
		cli.GetGlobalConfig(),
		faultStore,
		cli.Compression != compressionOff,
		cli.IAMAudit,
		cli.IAMPolicyStream(),
		scpProviderFor(cli.IAMEnforceSCPs, services),
		chainInterceptors(cli.serviceGateInterceptor(), cli.extensionInterceptor()),
	)
	if err != nil {
		return err
	}

	chaos.RegisterRoutes(chaosGroup, faultStore, registry)
	wiringstepfunctions.WireSDKIntegration(e, services, cli.GetGlobalConfig().GetRegion(), cli.EnforceIAM)
	wireAPIGatewayAWSServiceInvoker(e, services)
	wireSchedulerUniversalTargets(e, services, cli.GetGlobalConfig().GetRegion(), cli.EnforceIAM)
	wireCloudControlHandlers(e, services)
	wireServiceRoleAuthorizer(services, cli.EnforceIAM)
	wireRDSIAMAuth(e, services, cli.EnforceIAM)
	wireDSQLAuth(e, services, cli.EnforceIAM)
	wireNeptuneIAMAuth(services, cli.EnforceIAM)
	wireMemoryDBIAMAuth(services, cli.EnforceIAM)
	wireDocDBCA(e, services)
	wireKafkaAuth(e, services, cli.EnforceIAM)

	return nil
}

// compressionMiddleware returns the runtime response-compression middleware for
// the only two services where it applies: the dashboard and DynamoDB (opt-in gzip).
func compressionMiddleware(name string, enabled bool) []service.Middleware {
	if !enabled {
		return nil
	}

	switch name {
	case "Dashboard":
		return []service.Middleware{dashboard.CompressionMiddleware()}
	case "DynamoDB":
		return []service.Middleware{ddbbackend.CompressionMiddleware()}
	default:
		return nil
	}
}

func setupRegistry(
	e *echo.Echo,
	log *slog.Logger,
	services []service.Registerable,
	latencyMs int,
	enforceIAM bool,
	globalCfg *config.GlobalConfig,
	faultStore *chaos.FaultStore,
	compression bool,
	iamAudit bool,
	iamRecorder *iampolicystream.Recorder,
	scps iambackend.SCPProvider,
	interceptor service.Interceptor,
) (*service.Registry, error) {
	registry := service.NewRegistry()

	if latencyMs > 0 {
		registry.SetLatencyMs(latencyMs)
	}

	// Wire the live CloudTrail backend (if registered) as the registry's global
	// management-event recorder. This makes every mutating call to every
	// registered service show up in CloudTrail LookupEvents, without any
	// per-service integration code.
	if ctRecorder := findCloudTrailRecorder(services); ctRecorder != nil {
		registry.SetCloudTrailRecorder(ctRecorder)
	}

	// Chaos middleware runs outside the telemetry wrapper (as a global middleware).
	// It extracts service/region/operation directly from the HTTP request headers so
	// it does not depend on context values that are only set by the telemetry wrapper.
	registry.Use(service.JSONErrorMessageMiddleware())
	registry.Use(chaos.Middleware(faultStore))

	// Records the region of every request so the dashboard can discover which
	// regions hold data (see /dashboard/api/system/regions) without fanning
	// out to every AWS region.
	registry.Use(service.RegionTrackingMiddleware(globalCfg.GetRegion()))

	principalResolvers := buildPrincipalResolvers(services)
	if len(principalResolvers) > 0 {
		registry.Use(service.Middleware(principalMiddleware(principalResolvers)))
	}

	if enforceIAM || iamAudit {
		iamBackend := findIAMBackend(services)
		if iamBackend != nil {
			log.Info("IAM policy enforcement enabled")

			ecfg := iambackend.EnforcementConfig{
				Global:            globalCfg,
				ResourceProviders: buildResourcePolicyProviders(services),
				ActionExtractors:  buildActionExtractors(services),
				Recorder:          iamRecorder,
				Audit:             iamAudit,
				SCPs:              scps,
				ResourceOwners:    resourceOwnersFor(scps != nil, services),
				RCPExemptions:     rcpExemptionsFor(scps != nil, services),
			}

			registry.Use(service.Middleware(iambackend.EnforcementMiddleware(iamBackend, ecfg)))

			wireDAXAuthorizer(services, iamBackend, principalResolvers, ecfg)
		} else {
			log.Warn("IAM enforcement requested but IAM backend not found; enforcement disabled")
		}
	}

	for _, svc := range services {
		if err := registry.Register(svc, compressionMiddleware(svc.Name(), compression)...); err != nil {
			log.Error("Failed to register service", "service", svc.Name(), "error", err)

			return nil, err
		}
	}

	router := service.NewServiceRouter(registry).
		WithTargetGates(routegates.TargetGates()).
		WithCBORGates(routegates.CBORGates()).
		WithPathGates(routegates.PathGates()).
		WithAltGates(routegates.AltGates()).
		WithInterceptor(interceptor)
	e.Use(router.RouteHandler())

	return registry, nil
}

// launchPurgeWorker starts the TTL purge worker; it re-reads the TTL from config dynamically.
func launchPurgeWorker(
	janitorCtx, ctx context.Context,
	log *slog.Logger,
	cli *CLI,
	services []service.Registerable,
) {
	go func() {
		defer func() {
			if r := recover(); r != nil {
				log.ErrorContext(ctx, "purge worker: panic recovered",
					"panic", fmt.Sprintf("%v", r))
			}
		}()
		startPurgeWorker(janitorCtx, cli.globalConfig, services)
	}()
}

// in HTTP handlers, logs the panic and stack trace via slog, and returns an
// HTTP 500 response. Without this middleware, a single unhandled panic in any
// handler goroutine kills the entire server process immediately.
func panicRecoveryMiddleware() echo.MiddlewareFunc {
	const stackSize = 4 << 10 // 4 KB

	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) (err error) {
			defer func() {
				if r := recover(); r != nil {
					// Re-panic for http.ErrAbortHandler — it is not a real error
					// and must propagate to signal the transport layer.
					if rErr, ok := r.(error); ok && errors.Is(rErr, http.ErrAbortHandler) {
						panic(r)
					}

					panicErr, ok := r.(error)
					if !ok {
						panicErr = recoveredPanicError{val: r}
					}

					stack := make([]byte, stackSize)
					n := runtime.Stack(stack, false)
					logger.Load(c.Request().Context()).Error("panic recovered in HTTP handler",
						"error", panicErr, "stack", string(stack[:n]))

					// Record a metric so dashboards can alert on panic spikes.
					telemetry.RecordWorkerTask("http", "PanicRecovery", "error")

					err = c.JSON(http.StatusInternalServerError, map[string]string{
						"message": "internal server error",
					})
				}
			}()

			return next(c)
		}
	}
}

// dashboardRegionHeader carries the dashboard's selected region on unsigned browser requests.
const dashboardRegionHeader = "X-Gopherstack-Region"

// awsMetaMiddleware populates the per-request AWS metadata ctxbag (account,
// region, partition, request ID) and threads the same fields onto the context
// logger so every record emitted via logger.Load(ctx) is tagged uniformly.
// Backends read identity through awsmeta.Region(ctx)/awsmeta.Account(ctx)
// rather than re-deriving it from the raw request, giving every service a
// single, consistent source of request-scoped metadata and logging.
func awsMetaMiddleware(defaultRegion, defaultAccount string) echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error {
			req := c.Request()
			meta := awsmeta.FromRequest(req, defaultRegion)

			if r := req.Header.Get(dashboardRegionHeader); r != "" && req.Header.Get("Authorization") == "" &&
				regionpeers.ValidRegion(r) {
				meta.Region = r
			}

			// FromRequest defaults the account to awsmeta.DefaultAccount; honor
			// the operator-configured account when no per-request override was
			// supplied via the X-Amz-Account-Id header.
			if meta.Account == awsmeta.DefaultAccount && defaultAccount != "" {
				meta.Account = defaultAccount
			}

			// The request-id is set on the response (not the request) by
			// RequestIDMiddleware; carry it through so logs and metadata agree.
			if meta.RequestID == "" {
				meta.RequestID = c.Response().Header().Get("X-Amz-Request-Id")
			}

			ctx := awsmeta.Set(req.Context(), meta)
			ctx = logger.AddAttrs(
				ctx,
				slog.String("region", meta.Region),
				slog.String("account", meta.Account),
				slog.String("request_id", meta.RequestID),
			)
			c.SetRequest(req.WithContext(ctx))

			return next(c)
		}
	}
}

// recoveredPanicError wraps a non-error panic value recovered by panicRecoveryMiddleware.
type recoveredPanicError struct {
	val any
}

func (e recoveredPanicError) Error() string {
	return fmt.Sprintf("panic: %v", e.val)
}

// isMutatingMethod reports whether the HTTP method is a state-mutating method.
func isMutatingMethod(method string) bool {
	return method == http.MethodPost || method == http.MethodPut ||
		method == http.MethodPatch || method == http.MethodDelete
}
