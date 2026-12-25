package ec2_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/ec2"
)

// duplicateRuleViaSnapshot rewrites rule ruleID's tcp port to port in a
// snapshot round trip, recreating the duplicate rules older snapshots hold
// (Modify no longer allows them).
func duplicateRuleViaSnapshot(t *testing.T, b *ec2.InMemoryBackend, ruleID string, port int) {
	t.Helper()

	snap := string(b.Snapshot(t.Context()))
	start := strings.Index(snap, `"id":"`+ruleID+`"`)
	require.GreaterOrEqual(t, start, 0)

	end := start + strings.Index(snap[start:], "}")
	seg := snap[start:end]
	require.Contains(t, seg, `"fromPort"`)

	for _, f := range []string{"fromPort", "toPort"} {
		i := strings.Index(seg, `"`+f+`":`)
		j := i + strings.IndexAny(seg[i:], ",}")

		if j < i {
			j = len(seg)
		}

		seg = seg[:i] + fmt.Sprintf(`"%s":%d`, f, port) + seg[j:]
	}

	require.NoError(t, b.Restore(t.Context(), []byte(snap[:start]+seg+snap[end:])))
}
