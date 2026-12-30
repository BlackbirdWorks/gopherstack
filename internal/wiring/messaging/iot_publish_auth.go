package messaging

import (
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	iotbackend "github.com/blackbirdworks/gopherstack/services/iot"
	iotdataplanebackend "github.com/blackbirdworks/gopherstack/services/iotdataplane"
)

// WireIoTPublishAuthorizer lets HTTP Publish on the IoT data plane run the IoT custom authorizers.
func WireIoTPublishAuthorizer(byName map[string]service.Registerable) {
	dataH, ok := byName["IoTDataPlane"].(*iotdataplanebackend.Handler)
	if !ok {
		return
	}

	iotH, ok := byName["IoT"].(*iotbackend.Handler)
	if !ok {
		return
	}

	if auth, isAuth := iotH.Backend.(iotdataplanebackend.PublishAuthorizer); isAuth {
		dataH.Backend.SetPublishAuthorizer(auth)
	}
}
