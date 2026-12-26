package app

import (
	"context"

	gopherDNS "github.com/blackbirdworks/gopherstack/pkgs/dns"
	"github.com/blackbirdworks/gopherstack/pkgs/logger"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	azurearmbackend "github.com/blackbirdworks/gopherstack/services/azurearm"
	azureblobbackend "github.com/blackbirdworks/gopherstack/services/azureblob"
	azurekeyvaultbackend "github.com/blackbirdworks/gopherstack/services/azurekeyvault"
	azurequeuebackend "github.com/blackbirdworks/gopherstack/services/azurequeue"
	azureservicebusbackend "github.com/blackbirdworks/gopherstack/services/azureservicebus"
	azurestoragevhostbackend "github.com/blackbirdworks/gopherstack/services/azurestoragevhost"
	azuretablebackend "github.com/blackbirdworks/gopherstack/services/azuretable"
	cosmosdbbackend "github.com/blackbirdworks/gopherstack/services/cosmosdb"
	docdbbackend "github.com/blackbirdworks/gopherstack/services/docdb"
	ec2backend "github.com/blackbirdworks/gopherstack/services/ec2"
	elasticachebackend "github.com/blackbirdworks/gopherstack/services/elasticache"
	elasticsearchbackend "github.com/blackbirdworks/gopherstack/services/elasticsearch"
	lambdabackend "github.com/blackbirdworks/gopherstack/services/lambda"
	opensearchbackend "github.com/blackbirdworks/gopherstack/services/opensearch"
	rdsbackend "github.com/blackbirdworks/gopherstack/services/rds"
	rdsdatabackend "github.com/blackbirdworks/gopherstack/services/rdsdata"
	redshiftbackend "github.com/blackbirdworks/gopherstack/services/redshift"
	route53backend "github.com/blackbirdworks/gopherstack/services/route53"
	secretsmanagerbackend "github.com/blackbirdworks/gopherstack/services/secretsmanager"
	servicediscoverybackend "github.com/blackbirdworks/gopherstack/services/servicediscovery"
)

// startDNSAndTransparent starts the embedded DNS server, in transparent mode when enabled.
func startDNSAndTransparent(ctx context.Context, cli *CLI) (*transparentRuntime, *gopherDNS.Server, error) {
	if cli.Transparent.Enabled && !cli.Transparent.DisableInjection {
		return setupTransparent(ctx, cli.Transparent, cli.DNSListenAddr, cli.DNSResolveIP)
	}

	if cli.DNSListenAddr != "" {
		return nil, startEmbeddedDNS(ctx, cli.DNSListenAddr, cli.DNSResolveIP), nil
	}

	return nil, nil, nil
}

// startEmbeddedDNS creates and starts the embedded DNS server.
// Configuration errors and startup failures are logged as warnings; the server
// continues to run without DNS in those cases.
func startEmbeddedDNS(ctx context.Context, addr, resolveIP string) *gopherDNS.Server {
	log := logger.Load(ctx)

	dnsSrv, err := gopherDNS.New(gopherDNS.Config{
		ListenAddr: addr,
		ResolveIP:  resolveIP,
		Logger:     log,
	})
	if err != nil {
		log.WarnContext(ctx, "DNS server disabled (config error)", "error", err)

		return nil
	}

	if startErr := dnsSrv.Start(ctx); startErr != nil {
		log.WarnContext(ctx, "DNS server failed to start", "error", startErr)

		return nil
	}

	log.InfoContext(ctx, "DNS server started", "addr", addr)

	return dnsSrv
}

// wireLambdaDNS sets the DNS registrar on the Lambda backend so function URL
// hostnames are automatically registered when CreateFunctionUrlConfig is called.
func wireLambdaDNS(lambdaReg service.Registerable, dns lambdabackend.DNSRegistrar) {
	if lambdaReg == nil || dns == nil {
		return
	}

	lambdaH, ok := lambdaReg.(*lambdabackend.Handler)
	if !ok {
		return
	}

	if lambdaBk, bkOk := lambdaH.Backend.(*lambdabackend.InMemoryBackend); bkOk {
		lambdaBk.SetDNSRegistrar(dns)
	}
}

// wireRoute53DNS sets the DNS registrar on the Route 53 backend so that
// A and CNAME record sets are automatically registered in the embedded DNS server.
func wireRoute53DNS(r53Reg service.Registerable, dns route53backend.DNSRegistrar) {
	if r53Reg == nil || dns == nil {
		return
	}

	r53H, ok := r53Reg.(*route53backend.Handler)
	if !ok {
		return
	}

	bk, isMem := r53H.Backend.(*route53backend.InMemoryBackend)
	if isMem {
		bk.SetDNSRegistrar(dns)
	}
}

// wireRDSDNS sets the DNS registrar on the RDS backend so that instance hostnames
// are automatically registered with the embedded DNS server.
func wireRDSDNS(rdsReg service.Registerable, dns rdsbackend.DNSRegistrar) {
	if rdsReg == nil || dns == nil {
		return
	}

	rdsH, ok := rdsReg.(*rdsbackend.Handler)
	if !ok {
		return
	}

	rdsH.Backend.SetDNSRegistrar(dns)
}

// wireRDSData lets the RDS Data API reach docker-backed Aurora clusters, using
// Secrets Manager secrets for the database login.
func wireRDSData(dataReg, rdsReg, smReg service.Registerable) {
	dataH, dataOK := dataReg.(*rdsdatabackend.Handler)
	rdsH, rdsOK := rdsReg.(*rdsbackend.Handler)
	smH, smOK := smReg.(*secretsmanagerbackend.Handler)

	if !dataOK || !rdsOK || !smOK {
		return
	}

	dataBk, ok := dataH.Backend.(*rdsdatabackend.InMemoryBackend)
	if !ok {
		return
	}

	smBk, ok := smH.Backend.(*secretsmanagerbackend.InMemoryBackend)
	if !ok {
		return
	}

	dataBk.WithRealEngine(&rdsDataResolver{handler: rdsH}, smBk)
}

// wireManagedMasterSecrets lets RDS and DocumentDB back ManageMasterUserPassword with real Secrets Manager secrets.
func wireManagedMasterSecrets(byName map[string]service.Registerable) {
	smH, ok := byName["SecretsManager"].(*secretsmanagerbackend.Handler)
	if !ok {
		return
	}

	smBk, ok := smH.Backend.(*secretsmanagerbackend.InMemoryBackend)
	if !ok {
		return
	}

	if h, hok := byName["RDS"].(*rdsbackend.Handler); hok {
		h.SetSecretsStore(smBk)
	}

	if h, hok := byName["DocDB"].(*docdbbackend.Handler); hok {
		h.Backend.SetSecretsStore(smBk)
	}
}

// wireRedshiftDNS sets the DNS registrar on the Redshift backend so that cluster
// hostnames are automatically registered with the embedded DNS server.
func wireRedshiftDNS(redshiftReg service.Registerable, dns redshiftbackend.DNSRegistrar) {
	if redshiftReg == nil || dns == nil {
		return
	}

	redshiftH, ok := redshiftReg.(*redshiftbackend.Handler)
	if !ok {
		return
	}

	for _, b := range redshiftH.RegionBackends() {
		b.SetDNSRegistrar(dns)
	}
}

// wireOpenSearchDNS sets the DNS registrar on the OpenSearch backend so that domain
// hostnames are automatically registered with the embedded DNS server.
func wireOpenSearchDNS(osReg service.Registerable, dns opensearchbackend.DNSRegistrar) {
	if osReg == nil || dns == nil {
		return
	}

	osH, ok := osReg.(*opensearchbackend.Handler)
	if !ok {
		return
	}

	for _, sb := range osH.RegionBackends() {
		if bk, bkOk := sb.(*opensearchbackend.InMemoryBackend); bkOk {
			bk.SetDNSRegistrar(dns)
		}
	}
}

// wireElasticsearchDNS sets the DNS registrar on the Elasticsearch backend so that domain
// hostnames are automatically registered with the embedded DNS server.
func wireElasticsearchDNS(esReg service.Registerable, dns elasticsearchbackend.DNSRegistrar) {
	if esReg == nil || dns == nil {
		return
	}

	esH, ok := esReg.(*elasticsearchbackend.Handler)
	if !ok {
		return
	}

	esH.Backend.SetDNSRegistrar(dns)
}

// wireElastiCacheDNS sets the DNS registrar on the ElastiCache backend so
// cache cluster endpoints use AWS-style hostnames registered in the embedded DNS.
func wireElastiCacheDNS(ecReg service.Registerable, dns elasticachebackend.DNSRegistrar) {
	if ecReg == nil || dns == nil {
		return
	}

	ecH, ok := ecReg.(*elasticachebackend.Handler)
	if !ok {
		return
	}

	if ecBk, bkOk := ecH.Backend.(*elasticachebackend.InMemoryBackend); bkOk {
		ecBk.SetDNSRegistrar(dns)
	}
}

// wireEC2DNS sets the DNS registrar on the EC2 backend so that the synthetic
// public DNS hostnames generated by the docker compute provider can be
// resolved from outside the gopherstack process.
func wireEC2DNS(ec2Reg service.Registerable, dns ec2backend.DNSRegistrar) {
	if ec2Reg == nil || dns == nil {
		return
	}

	ec2H, ok := ec2Reg.(*ec2backend.Handler)
	if !ok {
		return
	}

	for _, bk := range ec2H.RegionBackends() {
		if ec2Bk, bkOk := bk.(*ec2backend.InMemoryBackend); bkOk {
			ec2Bk.SetDNSRegistrar(dns)
		}
	}
}

// wireAzureStorageVHost gives the shared Azure Storage virtual-hosted
// listener (services/azurestoragevhost) references to Blob/Queue/Table's
// already-initialized handlers, so it can delegate virtual-hosted-style
// requests to them (see that package's doc comment). A missing/wrong-typed dependency is a silent no-op, same as every
// other wire* helper in this file -- the vhost listener's own Handler()
// returns 400 for any service that never got wired.
func wireAzureStorageVHost(blobReg, queueReg, tableReg, vhostReg service.Registerable) {
	vhostH, ok := vhostReg.(*azurestoragevhostbackend.Handler)
	if !ok {
		return
	}

	if blobH, blobOk := blobReg.(*azureblobbackend.Handler); blobOk {
		vhostH.Blob = blobH
	}

	if queueH, queueOk := queueReg.(*azurequeuebackend.Handler); queueOk {
		vhostH.Queue = queueH
	}

	if tableH, tableOk := tableReg.(*azuretablebackend.Handler); tableOk {
		vhostH.Table = tableH
	}
}

// wireAzureARMResourceProviders gives ARM's registered Microsoft.ServiceBus
// resource provider a real ServiceBusEntities adapter over
// services/azureservicebus's already-constructed Handler, replacing its
// no-op default. This can't be wired at
// azurearm.Provider.Init time the way StorageAccountsProvider is (M7's
// pattern assumes the adapter is known at CLI-config-construction time) --
// ServiceBus's real backend is a sibling service's already-constructed
// runtime handler, only available here, at wireCrossServiceDependencies
// time, mirroring wireAzureStorageVHost's post-construction injection.
func wireAzureARMResourceProviders(armReg, sbReg, kvReg, cosmosReg, ehReg service.Registerable) {
	armH, ok := armReg.(*azurearmbackend.Handler)
	if !ok {
		return
	}

	wireAzureARMEventHubs(armReg, ehReg)

	if kvH, kvOk := kvReg.(*azurekeyvaultbackend.Handler); kvOk {
		kvAdapter := &azureKeyVaultsAdapter{backend: kvH.Backend}
		armH.Registry.SetKeyVaults(kvAdapter)
		armH.Registry.SetKeyVaultSecrets(kvAdapter)
	}

	if cosmosH, cosmosOk := cosmosReg.(*cosmosdbbackend.Handler); cosmosOk {
		armH.Registry.SetCosmosResources(&azureCosmosAdapter{handler: cosmosH})
	}

	sbH, ok := sbReg.(*azureservicebusbackend.Handler)
	if !ok {
		return
	}

	armH.Registry.SetServiceBusEntities(&azureServiceBusEntitiesAdapter{backend: sbH.Backend})
}

// wireServiceDiscoveryDNS sets the DNS registrar on the Cloud Map backend so
// RegisterInstance produces resolvable DNS records for DNS_PUBLIC/DNS_PRIVATE
// namespaces (HTTP namespaces have no DNS and are left alone).
func wireServiceDiscoveryDNS(sdReg service.Registerable, dns servicediscoverybackend.DNSRegistrar) {
	if sdReg == nil || dns == nil {
		return
	}

	sdH, ok := sdReg.(*servicediscoverybackend.Handler)
	if !ok {
		return
	}

	sdBk, ok := sdH.Backend.(*servicediscoverybackend.InMemoryBackend)
	if !ok {
		return
	}

	sdBk.SetDNSRegistrar(dns)
}

// wireServiceDiscoveryRoute53 connects the Cloud Map backend to Route 53 so DNS_PUBLIC/
// DNS_PRIVATE namespaces get a real hosted zone (see servicediscovery.HostedZoneCreator)
// instead of a synthetic HostedZoneId matching no real zone (gopherstack-chmx).
func wireServiceDiscoveryRoute53(sdReg, r53Reg service.Registerable) {
	sdH, ok := sdReg.(*servicediscoverybackend.Handler)
	if !ok {
		return
	}

	sdBk, bkOk := sdH.Backend.(*servicediscoverybackend.InMemoryBackend)
	if !bkOk {
		return
	}

	r53H, r53Ok := r53Reg.(*route53backend.Handler)
	if !r53Ok {
		return
	}

	r53Bk, r53BkOk := r53H.Backend.(*route53backend.InMemoryBackend)
	if !r53BkOk {
		return
	}

	sdBk.SetHostedZoneCreator(&sdHostedZoneAdapter{backend: r53Bk})
}

// sdHostedZoneAdapter adapts the Route53 backend to the servicediscovery.HostedZoneCreator
// interface.
type sdHostedZoneAdapter struct {
	backend *route53backend.InMemoryBackend
}

func (a *sdHostedZoneAdapter) CreateHostedZone(
	name, callerRef, comment string,
	private bool,
	vpcID, vpcRegion string,
) (string, error) {
	hz, err := a.backend.CreateHostedZone(name, callerRef, comment, private, "", vpcID, vpcRegion)
	if err != nil {
		return "", err
	}

	return hz.ID, nil
}
