// Package oci wires cross-service links between the OCI service emulators.
package oci

import "github.com/blackbirdworks/gopherstack/pkgs/service"

// Wire connects the OCI services registered in byName to each other.
func Wire(byName map[string]service.Registerable) {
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
