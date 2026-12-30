package securityhub

import (
	"errors"
	"fmt"
)

const maxOrgScopes = 10

var (
	errScopeTooMany  = errors.New("at most 10 Scopes.AwsOrganizations entries are allowed")
	errScopeEmpty    = errors.New("each Scopes.AwsOrganizations entry needs OrganizationId or OrganizationalUnitId")
	errScopeMixed    = errors.New("organization and unit entries cannot be combined in Scopes.AwsOrganizations")
	errScopeOrg      = errors.New("OrganizationId is not the caller's organization")
	errScopeNoOrgs   = errors.New("no organization is available to resolve Scopes")
	errScopeUnitGone = errors.New("organizational unit not found in the caller's organization")
)

// OrgScope is one Scopes.AwsOrganizations entry.
type OrgScope struct {
	OrganizationID       string
	OrganizationalUnitID string
}

// OrgDirectory is the Organizations tree Scopes resolve against.
type OrgDirectory interface {
	OrganizationID() (string, error)
	RootID() (string, error)
	AccountsUnder(parentID string) ([]string, error)
}

// SetOrgDirectory wires the Organizations tree used to resolve Scopes.AwsOrganizations.
func (b *InMemoryBackend) SetOrgDirectory(d OrgDirectory) {
	b.mu.Lock("SetOrgDirectory")
	defer b.mu.Unlock()

	b.orgDirectory = d
}

// ResolveOrgScopes returns the accounts the scopes select (entries combine with OR); nil means unscoped.
func (b *InMemoryBackend) ResolveOrgScopes(scopes []OrgScope) (map[string]struct{}, error) {
	if len(scopes) == 0 {
		return nil, nil //nolint:nilnil // nil set means no scoping
	}

	if len(scopes) > maxOrgScopes {
		return nil, errScopeTooMany
	}

	b.mu.RLock("ResolveOrgScopes")
	dir := b.orgDirectory
	b.mu.RUnlock()

	if dir == nil {
		return nil, errScopeNoOrgs
	}

	orgID, err := dir.OrganizationID()
	if err != nil {
		return nil, errScopeNoOrgs
	}

	byUnit := scopes[0].OrganizationalUnitID != ""
	accounts := map[string]struct{}{}

	for _, s := range scopes {
		if (s.OrganizationalUnitID != "") != byUnit {
			return nil, errScopeMixed
		}

		parent, perr := scopeParent(dir, orgID, s)
		if perr != nil {
			return nil, perr
		}

		ids, aerr := dir.AccountsUnder(parent)
		if aerr != nil {
			return nil, fmt.Errorf("%w: %s", errScopeUnitGone, parent)
		}

		for _, id := range ids {
			accounts[id] = struct{}{}
		}
	}

	return accounts, nil
}

func scopeParent(dir OrgDirectory, orgID string, s OrgScope) (string, error) {
	if s.OrganizationID != "" && s.OrganizationID != orgID {
		return "", errScopeOrg
	}

	switch {
	case s.OrganizationalUnitID != "":
		return s.OrganizationalUnitID, nil
	case s.OrganizationID != "":
		root, err := dir.RootID()
		if err != nil {
			return "", errScopeNoOrgs
		}

		return root, nil
	}

	return "", errScopeEmpty
}

func orgScopesFromBody(body map[string]any) []OrgScope {
	scopes, _ := body["Scopes"].(map[string]any)
	entries, _ := scopes["AwsOrganizations"].([]any)
	out := make([]OrgScope, 0, len(entries))

	for _, e := range entries {
		m, _ := e.(map[string]any)
		org, _ := m["OrganizationId"].(string)
		unit, _ := m["OrganizationalUnitId"].(string)
		out = append(out, OrgScope{OrganizationID: org, OrganizationalUnitID: unit})
	}

	return out
}

// inScope reports whether a row's account is selected; a nil set selects every account.
func inScope(accounts map[string]struct{}, row map[string]any) bool {
	if accounts == nil {
		return true
	}

	_, ok := accounts[asFindingString(row[keyAccountID])]

	return ok
}

func findingInScope(accounts map[string]struct{}, finding map[string]any) bool {
	if accounts == nil {
		return true
	}

	_, ok := accounts[asFindingString(finding[keyAwsAccountID])]

	return ok
}
