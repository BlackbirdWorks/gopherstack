package app

import (
	"context"

	"github.com/blackbirdworks/gopherstack/internal/wiring/common"
	wiringec2net "github.com/blackbirdworks/gopherstack/internal/wiring/ec2net"
	wiringobservability "github.com/blackbirdworks/gopherstack/internal/wiring/observability"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	directconnectbackend "github.com/blackbirdworks/gopherstack/services/directconnect"
	mediastorebackend "github.com/blackbirdworks/gopherstack/services/mediastore"
	mediastoredatabackend "github.com/blackbirdworks/gopherstack/services/mediastoredata"
	mqbackend "github.com/blackbirdworks/gopherstack/services/mq"
	rambackend "github.com/blackbirdworks/gopherstack/services/ram"
	secretsmanagerbackend "github.com/blackbirdworks/gopherstack/services/secretsmanager"
)

// wireSubnetLookups gives the services that read EC2 subnets their lookups.
func wireSubnetLookups(byName map[string]service.Registerable) {
	wireAMPScraperSources(byName)
	wireCloudHSMNetwork(byName)
	wireCloudHSMSharing(byName)
	wireDLMCompute(byName)
	wiringobservability.WireRUM(byName)
	wireConnectIntegrations(byName)
	wireGlobalAcceleratorIntegrations(byName)
	wiringec2net.WireSubnetLookups(byName)
}

// macSecSecretAdapter backs AssociateMacSecKey's raw CAK/CKN with a Secrets Manager secret.
type macSecSecretAdapter struct {
	secrets *secretsmanagerbackend.InMemoryBackend
}

func (a macSecSecretAdapter) CreateMacSecSecret(region, name, secretString string) (string, error) {
	return a.secrets.CreateManagedSecret(region, name, "", secretString)
}

// wireDirectConnectMacSecSecrets gives Direct Connect a Secrets Manager store for MACsec keys.
func wireDirectConnectMacSecSecrets(byName map[string]service.Registerable) {
	wireTimestreamInfluxDBIntegrations(byName)
	wireTimestreamQueryIntegrations(byName)

	dcH, ok := byName["DirectConnect"].(*directconnectbackend.Handler)
	if !ok {
		return
	}

	smH, ok := byName["SecretsManager"].(*secretsmanagerbackend.Handler)
	if !ok {
		return
	}

	if smBk, bok := smH.Backend.(*secretsmanagerbackend.InMemoryBackend); bok {
		dcH.Backend.SetMacSecSecretCreator(macSecSecretAdapter{secrets: smBk})
	}
}

// ramShareAdapter resolves RAM resource shares for services that reference them by ARN.
type ramShareAdapter struct {
	handler *rambackend.Handler
}

// ResourceShareResources implements mq.ResourceShareResolver.
func (a ramShareAdapter) ResourceShareResources(shareARN string) ([]string, bool) {
	b := a.handler.BackendFor(common.ARNRegion(shareARN))

	if _, err := b.GetResourceShare(shareARN); err != nil {
		return nil, false
	}

	var arns []string

	for _, assoc := range b.ListResources("SELF", []string{shareARN}, "") {
		arns = append(arns, assoc.AssociatedEntity)
	}

	return arns, true
}

// wireMQResourceShares lets Amazon MQ expand applied resource shares through RAM.
func wireMQResourceShares(byName map[string]service.Registerable) {
	ramH, ok := byName["RAM"].(*rambackend.Handler)
	if !ok {
		return
	}

	if h, hok := byName["MQ"].(*mqbackend.Handler); hok {
		if bk, bok := h.Backend.(*mqbackend.InMemoryBackend); bok {
			bk.SetResourceShareResolver(ramShareAdapter{handler: ramH})
		}
	}
}

// mediaStoreContainers resolves MediaStore containers for per-container data endpoints.
type mediaStoreContainers struct {
	backend mediastorebackend.StorageBackend
}

func (m mediaStoreContainers) ContainerExists(region, name string) bool {
	_, err := m.backend.DescribeContainer(mediastorebackend.WithRegion(context.Background(), region), name)

	return err == nil
}

// wireMediaStoreDataContainers lets MediaStore Data reject unknown containers.
func wireMediaStoreDataContainers(byName map[string]service.Registerable) {
	msH, ok := byName["MediaStore"].(*mediastorebackend.Handler)
	if !ok {
		return
	}

	if h, hok := byName["MediaStoreData"].(*mediastoredatabackend.Handler); hok {
		h.SetContainerResolver(mediaStoreContainers{backend: msH.Backend})
	}
}
