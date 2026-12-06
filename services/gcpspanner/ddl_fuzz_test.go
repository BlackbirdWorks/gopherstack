package gcpspanner_test

import (
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/gcpspanner"
)

const fuzzSeedTable = "CREATE TABLE t (id INT64, a STRING(10)) PRIMARY KEY (id), INTERLEAVE IN PARENT p ON DELETE"

func fuzzCorpus() []string {
	out := append(realWorldGoogleSQL(), realWorldPostgres()...)

	return append(out,
		"ALTER TABLE t SET ON DELETE CASCADE",
		"ALTER TABLE t SET ON DELETE",
		"ALTER TABLE t DROP COLUMN",
		"ALTER TABLE t DROP COLUMN IF EXISTS",
		"ALTER TABLE t ALTER COLUMN",
		"ALTER TABLE t ADD",
		"ALTER TABLE t ADD COLUMN",
		"ALTER TABLE IF EXISTS t ADD CONSTRAINT",
		"CREATE TABLE t (id INT64) PRIMARY KEY (id ]",
		"CREATE TABLE t (a ARRAY[1) PRIMARY KEY (a)",
		"RENAME TABLE a TO",
		"RENAME TABLE",
		"DROP",
		"DROP TABLE",
		"CREATE",
		"CREATE TABLE",
		"CREATE INDEX i ON",
		"CREATE INDEX i ON t (",
		"CREATE PROTO BUNDLE",
	)
}

func TestDDL_FuzzNeverPanicsOrStalls(t *testing.T) {
	t.Parallel()

	corpus := fuzzCorpus()
	rng := rand.New(rand.NewPCG(7, 11))
	punct := []string{"(", ")", "[", "]", "'", "\"", "`", "\\", "--", "/*", "*/", "#", ",", ".", "\x00", "\xff", "'''"}

	var cases []string

	for _, st := range corpus {
		for i := 0; i <= len(st); i += max(len(st)/16, 1) {
			cases = append(cases, st[:i], st[i:])
		}

		for range 6 {
			b := []byte(st)
			at := rng.IntN(len(b) + 1)
			b = append(b[:at], append([]byte(punct[rng.IntN(len(punct))]), b[at:]...)...)
			cases = append(cases, string(b))

			if len(st) > 1 {
				del := rng.IntN(len(st))
				cases = append(cases, st[:del]+st[del+1:])
			}
		}
	}

	cases = append(cases,
		strings.Repeat("(", 100_000), strings.Repeat("'", 100_001), strings.Repeat("`a", 50_000),
		"CREATE TABLE t ("+strings.Repeat("a INT64,", 20_000)+"z INT64) PRIMARY KEY (z)",
		"CREATE VIEW v AS SELECT "+strings.Repeat("/*", 50_000),
	)

	for _, postgres := range []bool{false, true} {
		for _, c := range cases {
			assert.NotPanics(t, func() {
				_, _ = gcpspanner.FoldDDL([]string{fuzzSeedTable, "CREATE TABLE p (id INT64) PRIMARY KEY (id)"},
					[]string{c}, postgres)
				_, _ = gcpspanner.FoldDDL(nil, []string{c}, postgres)
			}, "%q", c)
		}
	}
}

func TestOpFilter_FuzzNeverPanicsOrStalls(t *testing.T) {
	t.Parallel()

	corpus := []string{
		"done=true", "NOT done=true", "metadata.@type:CreateDatabaseMetadata AND done=true",
		"(done=true OR done=false) AND name:\"a b\"", "metadata.progress.start_time>=\"2024-01-01T00:00:00Z\"",
		"- done = true", "error.code != 0", "a:*", "((((a=b))))", "a=b OR", "AND", "()", "\"", "a <= ", "x.y.z:1",
	}
	rng := rand.New(rand.NewPCG(3, 5))
	punct := []string{"(", ")", "\"", " AND ", " OR ", "NOT ", "-", "=", ":", "<=", "\x00", "\xff", ".."}
	for _, st := range corpus {
		for i := 0; i <= len(st); i++ {
			assert.NotPanics(t, func() { _ = gcpspanner.ParseOpFilter(st[:i]) }, "%q", st[:i])
		}

		for range 40 {
			b := []byte(st)
			at := rng.IntN(len(b) + 1)
			b = append(b[:at], append([]byte(punct[rng.IntN(len(punct))]), b[at:]...)...)
			assert.NotPanics(t, func() { _ = gcpspanner.ParseOpFilter(string(b)) }, "%q", b)
		}
	}

	for _, big := range []string{
		strings.Repeat("(", 10_000), strings.Repeat("NOT ", 5_000) + "a=b", strings.Repeat("a=b AND ", 2_000),
		strings.Repeat("\"", 5_000),
	} {
		assert.NotPanics(t, func() { _ = gcpspanner.ParseOpFilter(big) })
	}
}

func TestDDL_HostileStatementsAreBounded(t *testing.T) {
	t.Parallel()

	huge := "CREATE TABLE t (" + strings.Repeat("a", 1<<20) + " INT64) PRIMARY KEY (a)"

	tests := []struct {
		name string
		stmt string
	}{
		{"one mebibyte statement", huge},
		{"ten thousand nested parentheses", "CREATE TABLE t (id INT64 DEFAULT (" + strings.Repeat("(", 10_000) + "1" +
			strings.Repeat(")", 10_000) + ")) PRIMARY KEY (id)"},
		{"unterminated single quote", "CREATE TABLE t (id INT64 DEFAULT ('abc) PRIMARY KEY (id)"},
		{"unterminated double quote", `CREATE TABLE "t (id bigint PRIMARY KEY)`},
		{"unterminated backtick", "CREATE TABLE `t (id INT64) PRIMARY KEY (id)"},
		{"unterminated block comment", "CREATE TABLE t (id INT64) /* PRIMARY KEY (id)"},
		{"nul bytes", "CREATE TABLE t\x00 (id\x00 INT64) PRIMARY KEY (id)"},
		{"nul in grant", "GRANT SELECT ON TABLE t\x00 TO ROLE r\x00"},
		{"nul in rename", "ALTER TABLE t RENAME TO \x00"},
		{"deep alter", "ALTER TABLE t ADD ROW DELETION POLICY (" + strings.Repeat("(", 10_000)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			for _, postgres := range []bool{false, true} {
				assert.NotPanics(t, func() {
					_, _ = gcpspanner.FoldDDL([]string{fuzzSeedTable}, []string{tt.stmt}, postgres)
					_, _ = gcpspanner.FoldDDL(nil, []string{tt.stmt}, postgres)
				})
			}
		})
	}
}

func TestDDL_WorkScalesLinearly(t *testing.T) { //nolint:paralleltest // AllocsPerRun panics in parallel tests
	shapes := []struct {
		build func(n int) string
		name  string
	}{
		{func(n int) string {
			return "CREATE TABLE t (" + strings.Repeat("a", n) + " INT64) PRIMARY KEY (a)"
		}, "long identifier"},
		{func(n int) string {
			return "CREATE TABLE t (" + strings.Repeat("a INT64,", n/8) + "z INT64) PRIMARY KEY (z)"
		}, "many columns"},
		{func(n int) string { return "CREATE VIEW v AS SELECT " + strings.Repeat("/*", n/2) }, "open comments"},
		{func(n int) string { return strings.Repeat("`a", n/2) }, "open backticks"},
	}

	const base = 16 << 10

	for _, sh := range shapes {
		small, large := sh.build(base), sh.build(4*base)
		allocs := func(stmt string) float64 {
			return testing.AllocsPerRun(3, func() { _, _ = gcpspanner.FoldDDL(nil, []string{stmt}, false) })
		}

		a1, a4 := allocs(small), allocs(large)

		// 4x the input may cost at most ~4x the allocations; quadratic work would show as ~16x.
		assert.LessOrEqual(t, a4, 5*a1+50, sh.name)
	}
}

func TestDDL_RejectsOversizedSchemaChange(t *testing.T) {
	t.Parallel()

	const limit = 10 << 20

	pad := func(n int) string { return "CREATE TABLE t (id INT64) PRIMARY KEY (id) /*" + strings.Repeat("x", n) }

	tests := []struct {
		name   string
		stmts  []string
		tooBig bool
	}{
		{"under limit", []string{"CREATE TABLE t (id INT64) PRIMARY KEY (id)"}, false},
		{"one statement over", []string{pad(limit)}, true},
		{"split across statements", []string{pad(limit / 2), pad(limit / 2)}, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, applied, err := gcpspanner.FoldDDLApplied(nil, tt.stmts, false)

			if tt.tooBig {
				require.Error(t, err)
				assert.Contains(t, err.Error(), "byte limit")
				assert.Zero(t, applied)

				return
			}

			require.NoError(t, err)
		})
	}
}
