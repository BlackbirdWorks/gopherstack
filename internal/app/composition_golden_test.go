package app

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/persistence"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
)

const (
	compositionGoldenPath = "internal/app/testdata/composition/composition.golden"
	compositionUpdateEnv  = "UPDATE_COMPOSITION_GOLDEN"
	compositionSectionTag = "## "
	compositionMaxDiff    = 30
)

type compositionSection struct {
	name  string
	lines []string
}

func providerLines() []string {
	providers := getServiceProviders()
	out := make([]string, 0, len(providers))

	for i, p := range providers {
		out = append(out, fmt.Sprintf("%03d\t%s\t%s", i, p.Name(), typeLabel(reflect.TypeOf(p))))
	}

	return out
}

func registryLines(t *testing.T, services []service.Registerable) []string {
	t.Helper()

	out := make([]string, 0, 2*len(services))
	reg := service.NewRegistry()

	for i, svc := range services {
		out = append(out, fmt.Sprintf("reg\t%03d\t%s\t%d", i, svc.Name(), svc.MatchPriority()))
		require.NoError(t, reg.Register(svc))
	}

	// NewServiceRouter stable-sorts the registry's slice in place; GetAll
	// afterwards is the order the router scans, ties broken by list order.
	_ = service.NewServiceRouter(reg)

	for i, e := range reg.GetAll() {
		out = append(out, fmt.Sprintf("router\t%03d\t%s\t%d", i, e.Registerable.Name(), e.Priority))
	}

	return out
}

func topLevelFields(data []byte) string {
	if len(data) == 0 {
		return "<empty>"
	}

	var obj map[string]any
	if err := json.Unmarshal(data, &obj); err != nil {
		return "<not-an-object>"
	}

	keys := make([]string, 0, len(obj))
	for k := range obj {
		keys = append(keys, k)
	}

	slices.Sort(keys)

	return strings.Join(keys, ",")
}

// persistenceLines mirrors what setupPersistence registers. That function is
// not called here: it also probes the container runtime.
func persistenceLines(ctx context.Context, services []service.Registerable) []string {
	// The region tracker is process-global: its content depends on which tests ran first.
	snaps := map[string]string{regionTrackerPersistenceName: "<process-global>"}

	for _, svc := range services {
		if p, ok := svc.(persistence.Persistable); ok {
			snaps[svc.Name()] = topLevelFields(p.Snapshot(ctx))
		}
	}

	keys := make([]string, 0, len(snaps))
	for k := range snaps {
		keys = append(keys, k)
	}

	slices.Sort(keys)

	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"\t"+snaps[k])
	}

	return out
}

func wiringLines(services []service.Registerable) []string {
	sorted := slices.Clone(services)
	slices.SortStableFunc(sorted, func(a, b service.Registerable) int { return strings.Compare(a.Name(), b.Name()) })

	out := make([]string, 0, len(sorted))
	for _, svc := range sorted {
		out = append(out, wiringFingerprint(svc)...)
	}

	return out
}

func capabilityLines(services []service.Registerable) []string {
	out := make([]string, 0, len(services))

	for _, svc := range services {
		var caps []string

		if p, ok := svc.(service.DashboardProvider); ok {
			caps = append(caps, "dashboard="+p.DashboardRoutePrefix())
		}

		if p, ok := svc.(service.ChaosProvider); ok {
			caps = append(caps, "chaos="+p.ChaosServiceName())
		}

		for name, ok := range map[string]bool{
			"worker":    implements[service.BackgroundWorker](svc),
			"shutdown":  implements[service.Shutdowner](svc),
			"reset":     implements[service.Resettable](svc),
			"purge":     implements[service.Purgeable](svc),
			"fis":       implements[service.FISActionProvider](svc),
			"persisted": implements[persistence.Persistable](svc),
		} {
			if ok {
				caps = append(caps, name)
			}
		}

		slices.Sort(caps)
		out = append(out, svc.Name()+"\t"+strings.Join(caps, ","))
	}

	slices.Sort(out)

	return out
}

func implements[T any](v any) bool {
	_, ok := v.(T)

	return ok
}

func buildComposition(t *testing.T) []compositionSection {
	t.Helper()

	e, services := newWiredEcho(t, CLI{})

	routes := make([]string, 0)
	for _, r := range e.Router().Routes() {
		routes = append(routes, r.Method+"\t"+r.Path)
	}

	slices.Sort(routes)
	routes = slices.Compact(routes)

	return []compositionSection{
		{"providers", providerLines()},
		{"registry", registryLines(t, services)},
		{"persistence", persistenceLines(t.Context(), services)},
		{"wiring", wiringLines(services)},
		{"capabilities", capabilityLines(services)},
		{"echo-routes", routes},
	}
}

func renderComposition(sections []compositionSection) string {
	var sb strings.Builder

	for _, s := range sections {
		sb.WriteString(compositionSectionTag + s.name + "\n")

		for _, l := range s.lines {
			sb.WriteString(l + "\n")
		}
	}

	return sb.String()
}

func parseComposition(text string) map[string][]string {
	out := map[string][]string{}
	cur := ""

	for line := range strings.SplitSeq(strings.TrimSuffix(text, "\n"), "\n") {
		if name, ok := strings.CutPrefix(line, compositionSectionTag); ok {
			cur = name
			out[cur] = nil

			continue
		}

		out[cur] = append(out[cur], line)
	}

	return out
}

// lineDiff trims the common prefix and suffix and lists what is left.
func lineDiff(want, got []string) string {
	pre := 0
	for pre < len(want) && pre < len(got) && want[pre] == got[pre] {
		pre++
	}

	ws, gs := len(want), len(got)
	for ws > pre && gs > pre && want[ws-1] == got[gs-1] {
		ws--
		gs--
	}

	var out []string

	for i, l := range want[pre:ws] {
		out = append(out, fmt.Sprintf("-%d: %s", pre+i+1, l))
	}

	for i, l := range got[pre:gs] {
		out = append(out, fmt.Sprintf("+%d: %s", pre+i+1, l))
	}

	if len(out) > compositionMaxDiff {
		more := len(out) - compositionMaxDiff
		out = append(out[:compositionMaxDiff], fmt.Sprintf("... %d more diff lines", more))
	}

	return strings.Join(out, "\n")
}

// Regenerate: UPDATE_COMPOSITION_GOLDEN=1 go test -run TestCompositionGolden ./internal/app/
// Routing decisions are covered separately by TestRoutingEquivalence.
func TestCompositionGolden(t *testing.T) {
	t.Parallel()

	sections := buildComposition(t)

	if os.Getenv(compositionUpdateEnv) != "" {
		require.NoError(t, os.WriteFile(compositionGoldenPath, []byte(renderComposition(sections)), 0o600))

		return
	}

	raw, err := os.ReadFile(compositionGoldenPath)
	require.NoError(t, err)

	want := parseComposition(string(raw))
	assert.Len(t, want, len(sections), "section set changed")

	for _, s := range sections {
		t.Run(s.name, func(t *testing.T) {
			t.Parallel()

			w, ok := want[s.name]
			require.True(t, ok, "section %q missing from golden", s.name)
			assert.Empty(t, lineDiff(w, s.lines), "composition changed vs golden (-want +got)")
		})
	}
}
