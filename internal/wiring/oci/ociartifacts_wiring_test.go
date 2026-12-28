package oci

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/gopherstack/pkgs/service"
	"github.com/blackbirdworks/gopherstack/services/ociartifacts"
	ociidentitybackend "github.com/blackbirdworks/gopherstack/services/ociidentity"
	ociobjectstorage "github.com/blackbirdworks/gopherstack/services/ociobjectstorage"
)

func TestWireOCIArtifactsSettingsAndLinking(t *testing.T) {
	t.Parallel()

	idH := ociidentitybackend.NewHandler(ociidentitybackend.NewInMemoryBackend())
	osH := ociobjectstorage.NewHandler(ociobjectstorage.NewInMemoryBackend())
	osH.Backend.SetNamespace("tenantns")
	artH := ociartifacts.NewHandler(ociartifacts.NewInMemoryBackend())

	assert.NotPanics(t, func() {
		wireOCIArtifacts(
			map[string]service.Registerable{"OCIIdentity": idH, "OCIObjectStorage": osH, "OCIArtifacts": artH},
		)
		wireOCIArtifacts(map[string]service.Registerable{"OCIArtifacts": artH})
	})

	assert.Equal(t, "tenantns", artH.Backend.Namespace())
}
