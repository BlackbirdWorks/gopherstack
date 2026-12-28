package oci

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/gopherstack/pkgs/service"
	ociidentitybackend "github.com/blackbirdworks/gopherstack/services/ociidentity"
	ocinosql "github.com/blackbirdworks/gopherstack/services/ocinosql"
)

func TestWireOCINoSQLSettingsAndLinking(t *testing.T) {
	t.Parallel()

	idH := ociidentitybackend.NewHandler(ociidentitybackend.NewInMemoryBackend())
	nosqlH := ocinosql.NewHandler(ocinosql.NewInMemoryBackend())

	assert.NotPanics(t, func() {
		wireOCINoSQL(map[string]service.Registerable{"OCIIdentity": idH, "OCINoSQL": nosqlH})
		wireOCINoSQL(map[string]service.Registerable{"OCINoSQL": nosqlH})
	})
}
