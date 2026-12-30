package secretsmanager

import (
	"context"
	"strings"

	arnpkg "github.com/blackbirdworks/gopherstack/pkgs/arn"
	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
)

const scopeSep = "@"

// scopeOf joins a non-default account and region into one lookup scope; a bare region is the default account's.
func scopeOf(account, region string) string {
	if account == "" {
		return region
	}

	return account + scopeSep + region
}

func splitScope(scope string) (string, string) {
	account, region, ok := strings.Cut(scope, scopeSep)
	if !ok {
		return "", scope
	}

	return account, region
}

func regionOfScope(scope string) string {
	_, region := splitScope(scope)

	return region
}

func (b *InMemoryBackend) scopeAccount(scope string) string {
	if account, _ := splitScope(scope); account != "" {
		return account
	}

	return b.accountID
}

// siblingScope is region within the account that owns scope.
func siblingScope(scope, region string) string {
	account, _ := splitScope(scope)

	return scopeOf(account, region)
}

// scopeFor is the lookup scope of the request's account and region.
func (b *InMemoryBackend) scopeFor(ctx context.Context) string {
	region := getRegion(ctx, b.region)
	if strings.Contains(region, scopeSep) {
		return region
	}

	return b.accountScope(awsmeta.Account(ctx), region)
}

func (b *InMemoryBackend) accountScope(account, region string) string {
	if account == "" || account == awsmeta.DefaultAccount || account == b.accountID {
		return region
	}

	return scopeOf(account, region)
}

// scopeFromARN is the scope of the secret an ARN names, falling back to the default region.
func (b *InMemoryBackend) scopeFromARN(resourceARN string) string {
	const accountIndex = 4

	parts := strings.Split(resourceARN, ":")

	account := ""
	if len(parts) > accountIndex {
		account = parts[accountIndex]
	}

	return b.accountScope(account, regionFromARN(resourceARN, b.region))
}

// arnScopeLocked is the scope holding the secret an ARN names: its account's, else the plain region's.
func (b *InMemoryBackend) arnScopeLocked(resourceARN string) string {
	scope := b.scopeFromARN(resourceARN)
	if _, ok := b.secretGet(scope, b.resolveName(scope, resourceARN)); ok {
		return scope
	}

	return regionFromARN(resourceARN, b.region)
}

// scopeForID is the caller's scope, or the scope of the account a full secret ARN names when a secret lives there.
func (b *InMemoryBackend) scopeForID(ctx context.Context, secretID string) string {
	const accountIndex = 4

	scope := b.scopeFor(ctx)
	if !arnpkg.HasService(secretID, "secretsmanager") {
		return scope
	}

	parts := strings.Split(secretID, ":")
	if len(parts) <= accountIndex || parts[accountIndex] == "" {
		return scope
	}

	named := b.accountScope(parts[accountIndex], regionOfScope(scope))
	if named == scope {
		return scope
	}

	b.mu.RLock("scopeForID")
	defer b.mu.RUnlock()

	if _, ok := b.secretGet(named, b.resolveName(named, secretID)); ok {
		return named
	}

	return scope
}
