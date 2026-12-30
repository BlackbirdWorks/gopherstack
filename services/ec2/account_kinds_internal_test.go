package ec2

import (
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var creatingVerb = regexp.MustCompile(`^(Create|Allocate|Import|Run|Request|Copy|Register|Purchase|Provision)`)

func registeredActions(h *Handler) []string {
	out := make([]string, 0, len(h.ops))
	for a := range h.ops {
		out = append(out, a)
	}

	return out
}

func classifyCreating(registered []string) ([]string, []string) {
	scoped, unscoped := scopedCreates(), unscopedCreates()

	var unclassified, both []string

	for _, a := range registered {
		if !creatingVerb.MatchString(a) {
			continue
		}

		_, s := scoped[a]
		_, u := unscoped[a]

		switch {
		case s && u:
			both = append(both, a)
		case !s && !u:
			unclassified = append(unclassified, a)
		}
	}

	return unclassified, both
}

func staleClassified(registered []string) []string {
	var stale []string

	for _, set := range []map[string][]string{scopedCreates(), unscopedAsKeys()} {
		for a := range set {
			if !slices.Contains(registered, a) {
				stale = append(stale, a)
			}
		}
	}

	return stale
}

func unscopedAsKeys() map[string][]string {
	out := map[string][]string{}
	for a := range unscopedCreates() {
		out[a] = nil
	}

	return out
}

func TestCreatingActionsAreClassified(t *testing.T) {
	t.Parallel()

	registered := registeredActions(NewHandler(NewInMemoryBackend("000000000000", "us-east-1")))
	unclassified, both := classifyCreating(registered)

	assert.Empty(t, unclassified, "creating actions neither scoped nor listed as unscoped")
	assert.Empty(t, both, "actions in both sets")
	assert.Empty(t, staleClassified(registered), "classified actions that are not registered")
}

func TestUnscopedGapsAreOpenInParity(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile("PARITY.md")
	require.NoError(t, err)

	front, _, _ := strings.Cut(strings.TrimPrefix(string(raw), "---\n"), "\n---")
	_, open, _ := strings.Cut(front, "items_still_open:")
	open = regexp.MustCompile(`\n[a-z_]+:`).Split(open, 2)[0]

	for a, reason := range unscopedCreates() {
		if reason == reasonTask || reason == reasonGap {
			assert.Contains(t, open, a, "unscoped action missing from items_still_open")
		}
	}
}

func TestScopedCreatePrefixesAreKnownKinds(t *testing.T) {
	t.Parallel()

	known := map[string]bool{pgNamePrefix: true, prefixLT: true}
	for _, k := range scopedKinds {
		known[k.prefix] = true
	}

	for action, prefixes := range scopedCreates() {
		for _, p := range prefixes {
			assert.True(t, known[p], "%s mints %q, which is not a scoped kind", action, p)
		}
	}
}
