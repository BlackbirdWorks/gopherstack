package app

import (
	"path/filepath"

	"github.com/blackbirdworks/gopherstack/pkgs/service"
	ociapigateway "github.com/blackbirdworks/gopherstack/services/ociapigateway"
	ociartifacts "github.com/blackbirdworks/gopherstack/services/ociartifacts"
	ocicontainerinstances "github.com/blackbirdworks/gopherstack/services/ocicontainerinstances"
	ocidatabase "github.com/blackbirdworks/gopherstack/services/ocidatabase"
	ocidns "github.com/blackbirdworks/gopherstack/services/ocidns"
	ocievents "github.com/blackbirdworks/gopherstack/services/ocievents"
	ocifilestorage "github.com/blackbirdworks/gopherstack/services/ocifilestorage"
	ociloadbalancer "github.com/blackbirdworks/gopherstack/services/ociloadbalancer"
	ocilogging "github.com/blackbirdworks/gopherstack/services/ocilogging"
	ocimonitoring "github.com/blackbirdworks/gopherstack/services/ocimonitoring"
	ocinosql "github.com/blackbirdworks/gopherstack/services/ocinosql"
)

// GetOCIAPIGatewaySettings returns OCI API Gateway settings (ociapigateway.ConfigProvider).
func (c *CLI) GetOCIAPIGatewaySettings() ociapigateway.Settings { return c.OCIAPIGateway }

// GetOCIArtifactsSettings returns OCI Artifacts settings (ociartifacts.ConfigProvider).
func (c *CLI) GetOCIArtifactsSettings() ociartifacts.Settings { return c.OCIArtifacts }

// GetOCIContainerInstancesSettings returns OCI Container Instances settings (ocicontainerinstances.ConfigProvider).
func (c *CLI) GetOCIContainerInstancesSettings() ocicontainerinstances.Settings {
	return c.OCIContainerInstances
}

// GetOCIContainerInstancesHandler returns the OCIContainerInstances handler for the dashboard proxy.
//
//nolint:ireturn // architecturally required to return interface
func (c *CLI) GetOCIContainerInstancesHandler() service.Registerable {
	return c.ociContainerInstancesHandler
}

// GetOCIDatabaseSettings returns OCI Database settings (ocidatabase.ConfigProvider).
func (c *CLI) GetOCIDatabaseSettings() ocidatabase.Settings { return c.OCIDatabase }

// GetOCIDatabaseDumpDir keeps manual backup files under the data dir when --persist is on
// (ocidatabase.DumpDirConfig).
func (c *CLI) GetOCIDatabaseDumpDir() string {
	if !c.Persist {
		return ""
	}

	return filepath.Join(c.resolvedDataDir(), "ocidatabase-dumps")
}

// GetOCIDatabaseHandler returns the OCIDatabase handler for the dashboard proxy.
//
//nolint:ireturn // architecturally required to return interface
func (c *CLI) GetOCIDatabaseHandler() service.Registerable { return c.ociDatabaseHandler }

// GetOCIDNSSettings returns OCI DNS settings (ocidns.ConfigProvider).
func (c *CLI) GetOCIDNSSettings() ocidns.Settings { return c.OCIDNS }

// GetOCIDNSHandler returns the OCIDNS handler for the dashboard proxy.
//
//nolint:ireturn // architecturally required to return interface
func (c *CLI) GetOCIDNSHandler() service.Registerable { return c.ociDNSHandler }

// GetOCIEventsSettings returns OCI Events settings (ocievents.ConfigProvider).
func (c *CLI) GetOCIEventsSettings() ocievents.Settings { return c.OCIEvents }

// GetOCIFileStorageSettings returns OCI File Storage settings (ocifilestorage.ConfigProvider).
func (c *CLI) GetOCIFileStorageSettings() ocifilestorage.Settings { return c.OCIFileStorage }

// GetOCIFileStorageEngine returns the OCI File Storage engine mode (ocifilestorage.EngineConfigProvider). The NFS
// engine needs no container runtime, so the global --engines switch does not turn it on.
func (c *CLI) GetOCIFileStorageEngine() string { return c.OCIFileStorage.Engine }

// GetOCIFileStorageHandler returns the OCIFileStorage handler.
//
//nolint:ireturn // architecturally required to return interface
func (c *CLI) GetOCIFileStorageHandler() service.Registerable { return c.ociFileStorageHandler }

// GetOCILoadBalancerSettings returns OCI Load Balancer settings (ociloadbalancer.ConfigProvider).
func (c *CLI) GetOCILoadBalancerSettings() ociloadbalancer.Settings { return c.OCILoadBalancer }

// GetOCILoggingSettings returns OCI Logging settings (ocilogging.ConfigProvider).
func (c *CLI) GetOCILoggingSettings() ocilogging.Settings { return c.OCILogging }

// GetOCIMonitoringSettings returns OCI Monitoring settings (ocimonitoring.ConfigProvider).
func (c *CLI) GetOCIMonitoringSettings() ocimonitoring.Settings { return c.OCIMonitoring }

// GetOCINoSQLSettings returns OCI NoSQL settings (ocinosql.ConfigProvider).
func (c *CLI) GetOCINoSQLSettings() ocinosql.Settings { return c.OCINoSQL }
