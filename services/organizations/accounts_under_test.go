package organizations_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAccountsUnder(t *testing.T) {
	t.Parallel()

	b, root := newOrgBackend(t)

	outer, err := b.CreateOrganizationalUnit(root, "outer", nil)
	require.NoError(t, err)

	inner, err := b.CreateOrganizationalUnit(outer.ID, "inner", nil)
	require.NoError(t, err)

	other, err := b.CreateOrganizationalUnit(root, "other", nil)
	require.NoError(t, err)

	place := func(name, email, parent string) string {
		st, cerr := b.CreateAccount(name, email, "", "", nil)
		require.NoError(t, cerr)
		require.NoError(t, b.MoveAccount(st.AccountID, root, parent))

		return st.AccountID
	}

	deep := place("deep", "deep@example.com", inner.ID)
	shallow := place("shallow", "shallow@example.com", outer.ID)
	elsewhere := place("elsewhere", "elsewhere@example.com", other.ID)

	tests := []struct {
		name    string
		parent  string
		want    []string
		wantErr bool
	}{
		{name: "nested ou", parent: outer.ID, want: []string{deep, shallow}},
		{name: "leaf ou", parent: inner.ID, want: []string{deep}},
		{name: "sibling ou", parent: other.ID, want: []string{elsewhere}},
		{name: "unknown ou", parent: "ou-aaaa-bbbbbbbb", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, aerr := b.AccountsUnder(tt.parent)
			if tt.wantErr {
				require.Error(t, aerr)

				return
			}

			require.NoError(t, aerr)
			assert.ElementsMatch(t, tt.want, got)
		})
	}
}
