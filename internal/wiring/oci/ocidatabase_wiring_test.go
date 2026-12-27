package oci

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/service"
	ocicorebackend "github.com/blackbirdworks/gopherstack/services/ocicore"
	"github.com/blackbirdworks/gopherstack/services/ocidatabase"
	ociidentitybackend "github.com/blackbirdworks/gopherstack/services/ociidentity"
)

func TestWireOCIDatabaseAgainstCoreAndIdentity(t *testing.T) {
	t.Parallel()

	idH := ociidentitybackend.NewHandler(ociidentitybackend.NewInMemoryBackend())
	coreH := ocicorebackend.NewHandler(ocicorebackend.NewInMemoryBackend())
	dbH := ocidatabase.NewHandler(ocidatabase.NewInMemoryBackend())

	assert.NotPanics(t, func() { wireOCIDatabase(map[string]service.Registerable{"OCIDatabase": dbH}) })
	assert.NotPanics(t, func() { wireOCIDatabase(map[string]service.Registerable{}) })

	wireOCIDatabase(map[string]service.Registerable{"OCIIdentity": idH, "OCICore": coreH, "OCIDatabase": dbH})

	_, err := dbH.Backend.ListBackups(
		ocidatabase.BackupFilter{Compartment: "ocid1.compartment.oc1..ghost"},
		ocidatabase.ListOpts{},
	)
	require.Error(t, err, "compartments are checked against OCI Identity")
}
