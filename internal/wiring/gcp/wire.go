// Package gcp wires cross-service links between the GCP service emulators.
package gcp

import "github.com/blackbirdworks/gopherstack/pkgs/service"

// WireKeyAndIdentityLinks connects customer-managed keys and push OIDC identity.
func WireKeyAndIdentityLinks(byName map[string]service.Registerable) {
	wireGCPCMEK(byName)
	wireGCPPubSubIdentity(byName)
}

// WireServiceLinks connects the scheduler, functions, data, observability and
// storage-consuming GCP services.
func WireServiceLinks(byName map[string]service.Registerable) {
	wireGCPScheduler(byName)
	wireGCPFunctions(byName)
	wireGCPBigQuery(byName)
	wireGCPSQL(byName)
	wireGCPLogging(byName)
	wireGCPMonitoring(byName)
	wireGCPStorageConsumers(byName)
}
