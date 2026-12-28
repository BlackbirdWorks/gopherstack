package oci

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/gopherstack/pkgs/service"
	ocicontainerinstances "github.com/blackbirdworks/gopherstack/services/ocicontainerinstances"
	ociidentitybackend "github.com/blackbirdworks/gopherstack/services/ociidentity"
)

func TestWireOCIContainerInstancesSettingsAndLinking(t *testing.T) {
	t.Parallel()

	idH := ociidentitybackend.NewHandler(ociidentitybackend.NewInMemoryBackend())
	h := ocicontainerinstances.NewHandler(ocicontainerinstances.NewInMemoryBackend())

	assert.NotPanics(t, func() {
		wireOCIContainerInstances(map[string]service.Registerable{"OCIIdentity": idH, "OCIContainerInstances": h})
		wireOCIContainerInstances(map[string]service.Registerable{"OCIContainerInstances": h})
	})
}
