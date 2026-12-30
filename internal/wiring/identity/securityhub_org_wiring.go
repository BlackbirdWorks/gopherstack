package identity

import (
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	organizationsbackend "github.com/blackbirdworks/gopherstack/services/organizations"
	securityhubbackend "github.com/blackbirdworks/gopherstack/services/securityhub"
)

// wireSecurityHubOrganizations gives Security Hub the Organizations OU tree behind Scopes.AwsOrganizations.
func wireSecurityHubOrganizations(byName map[string]service.Registerable) {
	hubH, ok := byName["SecurityHub"].(*securityhubbackend.Handler)
	if !ok {
		return
	}

	hubBk, ok := hubH.Backend.(*securityhubbackend.InMemoryBackend)
	if !ok {
		return
	}

	orgH, ok := byName["Organizations"].(*organizationsbackend.Handler)
	if !ok {
		return
	}

	if orgBk, bkOK := orgH.Backend.(*organizationsbackend.InMemoryBackend); bkOK {
		hubBk.SetOrgDirectory(securityHubOrgs{org: orgBk})
	}
}

type securityHubOrgs struct {
	org *organizationsbackend.InMemoryBackend
}

func (o securityHubOrgs) OrganizationID() (string, error) {
	org, err := o.org.DescribeOrganization()
	if err != nil {
		return "", err
	}

	return org.ID, nil
}

func (o securityHubOrgs) RootID() (string, error) {
	roots, err := o.org.ListRoots()
	if err != nil || len(roots) == 0 {
		return "", err
	}

	return roots[0].ID, nil
}

func (o securityHubOrgs) AccountsUnder(parentID string) ([]string, error) {
	return o.org.AccountsUnder(parentID)
}
