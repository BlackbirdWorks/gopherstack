package app

import (
	"time"

	"github.com/blackbirdworks/gopherstack/services/azurekeyvault"
	"github.com/blackbirdworks/gopherstack/services/azureservicebus"
)

// azureServiceBusEntitiesAdapter adapts services/azureservicebus's
// StorageBackend to services/azurearm.ServiceBusEntities, translating
// azurearm's primitive-typed calls into azureservicebus.EntityConfig -- see
// azurearm/interfaces.go's ServiceBusEntities doc comment for why azurearm
// itself never imports azureservicebus directly. Wired by cli.go's
// wireAzureARMResourceProviders.
type azureServiceBusEntitiesAdapter struct {
	backend azureservicebus.StorageBackend
}

func (a *azureServiceBusEntitiesAdapter) CreateQueue(
	name string,
	lockDuration, defaultMessageTTL time.Duration,
	maxDeliveryCount int,
) error {
	_, err := a.backend.CreateQueue(name, azureservicebus.EntityConfig{
		LockDuration:      lockDuration,
		DefaultMessageTTL: defaultMessageTTL,
		MaxDeliveryCount:  maxDeliveryCount,
	})

	return err
}

func (a *azureServiceBusEntitiesAdapter) DeleteQueue(name string) error {
	return a.backend.DeleteQueue(name)
}
func (a *azureServiceBusEntitiesAdapter) QueueExists(name string) bool {
	return a.backend.QueueExists(name)
}

func (a *azureServiceBusEntitiesAdapter) CreateTopic(name string, defaultMessageTTL time.Duration) error {
	_, err := a.backend.CreateTopic(name, azureservicebus.EntityConfig{DefaultMessageTTL: defaultMessageTTL})

	return err
}

func (a *azureServiceBusEntitiesAdapter) DeleteTopic(name string) error {
	return a.backend.DeleteTopic(name)
}
func (a *azureServiceBusEntitiesAdapter) TopicExists(name string) bool {
	return a.backend.TopicExists(name)
}

func (a *azureServiceBusEntitiesAdapter) CreateSubscription(
	topic, name string,
	lockDuration time.Duration,
	maxDeliveryCount int,
) error {
	_, err := a.backend.CreateSubscription(topic, name, azureservicebus.EntityConfig{
		LockDuration:     lockDuration,
		MaxDeliveryCount: maxDeliveryCount,
	})

	return err
}

func (a *azureServiceBusEntitiesAdapter) DeleteSubscription(topic, name string) error {
	return a.backend.DeleteSubscription(topic, name)
}

func (a *azureServiceBusEntitiesAdapter) SubscriptionExists(topic, name string) bool {
	return a.backend.SubscriptionExists(topic, name)
}

// services/azurearm.KeyVaults (see azurearm/interfaces.go).
type azureKeyVaultsAdapter struct {
	backend *azurekeyvault.InMemoryBackend
}

func (a *azureKeyVaultsAdapter) CreateVault(name string, retentionDays int, purgeProtection bool) {
	a.backend.CreateVault(
		name,
		azurekeyvault.VaultOptions{RetentionDays: retentionDays, PurgeProtection: purgeProtection},
	)
}

func (a *azureKeyVaultsAdapter) DeleteVault(name string) { a.backend.DeleteVault(name) }

func (a *azureKeyVaultsAdapter) SoftDeleteVault(name string) { a.backend.SoftDeleteVault(name) }

func (a *azureKeyVaultsAdapter) RecoverVault(name string) { a.backend.RecoverVault(name) }

func (a *azureKeyVaultsAdapter) PurgeVault(name string) { a.backend.PurgeVault(name) }

// SecretValue reads a secret's value for container app keyVaultUrl references.
func (a *azureKeyVaultsAdapter) SecretValue(vault, name, version string) (string, error) {
	s, err := a.backend.GetSecret(vault, "", name, version)
	if err != nil {
		return "", err
	}

	if s.Value == nil {
		return "", nil
	}

	return *s.Value, nil
}
