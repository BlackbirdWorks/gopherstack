package identity

import (
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	organizationsbackend "github.com/blackbirdworks/gopherstack/services/organizations"
	secretsmanagerbackend "github.com/blackbirdworks/gopherstack/services/secretsmanager"
)

// wireSecretsManagerOrganizations gives Secrets Manager the Organizations membership behind ReplicaRestriction SameOrg.
func wireSecretsManagerOrganizations(byName map[string]service.Registerable) {
	smH, ok := byName["SecretsManager"].(*secretsmanagerbackend.Handler)
	if !ok {
		return
	}

	smBk, ok := smH.Backend.(*secretsmanagerbackend.InMemoryBackend)
	if !ok {
		return
	}

	orgH, ok := byName["Organizations"].(*organizationsbackend.Handler)
	if !ok {
		return
	}

	if orgBk, bkOK := orgH.Backend.(*organizationsbackend.InMemoryBackend); bkOK {
		smBk.SetOrganizationMembership(stsWorkloadLookup{org: orgBk})
	}
}
