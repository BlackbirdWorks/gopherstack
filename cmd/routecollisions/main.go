// Command routecollisions regenerates the RouteMatcher over-claim candidate
// list for gopherstack-op3e (see services/_ROUTE_COLLISIONS.md).
//
// gopherstack-op3e found that inspector2 and macie2 both claimed
// "/findings*" and "/members*" unconditionally in their RouteMatcher, and
// both register (internal/app/providers.go's getServiceProviders chain) before securityhub --
// so pkgs/service/router.go, which evaluates matchers in priority order and
// takes the first that returns true, sent every securityhub findings/members
// request to the wrong service. Unit tests never caught it because they call
// h.Handler() directly, bypassing RouteMatcher and the router entirely. This
// tool asks the opposite of what a prior sweep (gopherstack-k9bl) asked --
// not "does each matcher accept its own paths" but "does it also accept
// paths that belong to somebody else."
//
// For every services/<dir>, it parses every non-test .go file with go/ast,
// locates each RouteMatcher() service.Matcher method (there can be more than
// one per package: bedrock's agents dispatcher, redshift's serverless
// handler, s3/dynamodb's differently-named receivers), and extracts the
// path-prefix string literals it tests against the request path -- both
// literal ("/findings/") and package-const-resolved ("/"+pathAnalyzer). It
// also resolves each service's MatchPriority() and its registration order
// from internal/app/providers.go's getServiceProviders chain, and flags whether the matcher
// already gates any of its claims behind a SigV4 signing-service check
// (httputils.ExtractServiceFromRequest, or a local isXRequest helper) --
// the established disambiguation pattern (securityhub, mediapackage, iot,
// managedblockchain, ...).
//
// This is a CANDIDATE list only, built by text/regex extraction over a
// RouteMatcher body -- it does not simulate the router. A flagged
// "collision" still needs a human read of both services' matchers (prefix
// vs. exact, nested-path narrowing, an existing guard that isn't reflected
// in this coarse per-service "guarded" bit) before it is a confirmed bug --
// see services/_ROUTE_COLLISIONS.md for the triage already done.
//
// Usage:
//
//	go run ./cmd/routecollisions            # ranked collision summary to stdout
//	go run ./cmd/routecollisions -json out.json   # full per-service claim detail
package main

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
)

func main() {
	jsonOut := flag.String("json", "", "write full per-service claim detail to this path as JSON")
	unclaimed := flag.Bool(
		"unclaimed", false,
		"report dispatcher path literals no RouteMatcher claim covers (gopherstack-blzga), "+
			"instead of the default over-claim collision report",
	)
	why := flag.Bool(
		"why", false,
		"print the recognized guard construct (file:line + shape) behind every guarded winner/loser, "+
			"so a collision row can be verified without re-reading the matcher source",
	)
	flag.Parse()

	if *unclaimed {
		hits, err := runUnclaimed()
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}

		printUnclaimedReport(hits)

		return
	}

	results, err := run()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	if *jsonOut != "" {
		if writeErr := writeJSONReport(*jsonOut, results); writeErr != nil {
			fmt.Fprintln(os.Stderr, "write json out:", writeErr)
			os.Exit(1)
		}
	}

	printCollisionReport(results, *why)
}

func run() ([]svcInfo, error) {
	root, dirs, priorityConsts, err := loadServiceDirs()
	if err != nil {
		return nil, err
	}

	var cliSrc []byte

	for _, p := range []string{"internal/app/cli_wiring.go", "internal/app/providers.go"} {
		b, readErr := os.ReadFile(filepath.Join(root, p))
		if readErr != nil {
			return nil, fmt.Errorf("read %s: %w", p, readErr)
		}

		cliSrc = append(cliSrc, b...)
	}

	regOrder := parseRegOrder(cliSrc, parseAliasToDir(cliSrc))

	return analyzeAllDirs(root, dirs, regOrder, priorityConsts), nil
}

// loadServiceDirs is the prep shared by run() and runUnclaimed(): the
// repo root, every services/<dir> name, and the MatchPriority const table.
func loadServiceDirs() (string, []string, map[string]int, error) {
	root, err := os.Getwd()
	if err != nil {
		return "", nil, nil, fmt.Errorf("getwd: %w", err)
	}

	priorityConsts, err := parsePriorityConsts(filepath.Join(root, "pkgs", "service", "priorities.go"))
	if err != nil {
		return "", nil, nil, fmt.Errorf("parse priorities.go: %w", err)
	}

	dirs, err := listServiceDirs(filepath.Join(root, "services"))
	if err != nil {
		return "", nil, nil, fmt.Errorf("list services: %w", err)
	}

	return root, dirs, priorityConsts, nil
}

func analyzeAllDirs(root string, dirs []string, regOrder, priorityConsts map[string]int) []svcInfo {
	var results []svcInfo

	for _, dir := range dirs {
		infos, analyzeErr := analyzeDir(filepath.Join(root, "services", dir), dir, priorityConsts)
		if analyzeErr != nil {
			fmt.Fprintf(os.Stderr, "analyze %s: %v\n", dir, analyzeErr)

			continue
		}

		for i := range infos {
			infos[i].RegOrder = regOrder[dir]
		}

		results = append(results, infos...)
	}

	sort.SliceStable(results, func(i, j int) bool {
		if results[i].Priority != results[j].Priority {
			return results[i].Priority > results[j].Priority
		}

		return results[i].RegOrder < results[j].RegOrder
	})

	return results
}

func writeJSONReport(path string, results []svcInfo) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()

	enc := jsontext.NewEncoder(f, jsonx.V1(), jsontext.Multiline(true), jsontext.WithIndent("  "))

	return json.MarshalEncode(enc, results)
}

func listServiceDirs(servicesDir string) ([]string, error) {
	entries, err := os.ReadDir(servicesDir)
	if err != nil {
		return nil, err
	}

	var dirs []string

	for _, e := range entries {
		if e.IsDir() {
			dirs = append(dirs, e.Name())
		}
	}

	sort.Strings(dirs)

	return dirs, nil
}

func parseAliasToDir(cliSrc []byte) map[string]string {
	out := map[string]string{}

	for _, m := range importAliasRe.FindAllStringSubmatch(string(cliSrc), -1) {
		out[m[1]] = m[2]
	}

	return out
}

// parseRegOrder scans internal/app/providers.go in file order for &alias.XxxProvider{} references
// and assigns each directory the index of its FIRST such reference, which is
// its effective registration order for router.go's SliceStable priority sort.
func parseRegOrder(cliSrc []byte, aliasToDir map[string]string) map[string]int {
	out := map[string]int{}
	idx := 0

	for _, m := range providerRefRe.FindAllStringSubmatch(string(cliSrc), -1) {
		dir, ok := aliasToDir[m[1]]
		if !ok {
			continue
		}

		if _, seen := out[dir]; !seen {
			out[dir] = idx
			idx++
		}
	}

	return out
}

func parsePriorityConsts(path string) (map[string]int, error) {
	src, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	out := map[string]int{}

	for _, m := range priorityRe.FindAllStringSubmatch(string(src), -1) {
		n, convErr := strconv.Atoi(m[2])
		if convErr != nil {
			continue
		}

		out[m[1]] = n
	}

	return out, nil
}

// pkgData accumulates everything analyzeDir needs across every non-test .go
// file in a single services/<dir> package: the const/priority/slice lookup
// tables extracted from source, every RouteMatcher method found, and the raw
// source bytes each was found in (bodyText needs the exact file it came
// from, since multiple files in one dir can each declare their own
// RouteMatcher, e.g. redshift's serverless handler).
type pkgData struct {
	fset           *token.FileSet
	consts         map[string]string
	selectorConsts map[string]string
	intConsts      map[string]int
	sliceConsts    map[string][]string
	srcByFile      map[string][]byte
	// srcByFileNoComments is srcByFile with every comment's bytes blanked
	// out (byte-length- and newline-preserving, so fset offsets still
	// address correctly). Only the -unclaimed dispatch chase uses this --
	// see bodyTextNoComments's doc comment for why a doc comment
	// mentioning a path literal (very common in this repo) would otherwise
	// read as a dispatcher claim.
	srcByFileNoComments map[string][]byte
	namedBodies         map[string]ast.Node
	matchPriorityBody   string
	routeMatchers       []*ast.FuncDecl
	// handlerFuncs holds every method literally named "Handler" -- the
	// service.Service.Handler() echo.HandlerFunc entry point every
	// Registerable type must implement (bedrock/redshift have more than
	// one Registerable per package, hence a slice, mirroring routeMatchers).
	// This is the dispatch-side sweep's chase starting point (-unclaimed).
	handlerFuncs []*ast.FuncDecl
}

// analyzeDir parses every non-test .go file in a service directory, builds a
// package-wide string-const table, then finds every RouteMatcher method and
// extracts the path claims from its body text.
func analyzeDir(dir, name string, priorityConsts map[string]int) ([]svcInfo, error) {
	pd, err := parsePackage(dir)
	if err != nil {
		return nil, err
	}

	if len(pd.routeMatchers) == 0 {
		return nil, nil
	}

	priority := resolvePriority(pd.matchPriorityBody, pd.selectorConsts, pd.intConsts, priorityConsts)

	return buildServiceInfos(pd, name, priority), nil
}

func parsePackage(dir string) (*pkgData, error) {
	files, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}

	pd := &pkgData{
		fset:                token.NewFileSet(),
		consts:              map[string]string{},
		selectorConsts:      map[string]string{},
		intConsts:           map[string]int{},
		srcByFile:           map[string][]byte{},
		srcByFileNoComments: map[string][]byte{},
		namedBodies:         map[string]ast.Node{},
	}

	var pkgSrc strings.Builder

	for _, fe := range files {
		if !isPackageGoFile(fe) {
			continue
		}

		if parseErr := parsePackageFile(pd, dir, fe.Name(), &pkgSrc); parseErr != nil {
			return nil, parseErr
		}
	}

	pd.sliceConsts = extractSliceConsts(pkgSrc.String(), pd.consts)

	return pd, nil
}

func isPackageGoFile(fe os.DirEntry) bool {
	return !fe.IsDir() && strings.HasSuffix(fe.Name(), ".go") && !strings.HasSuffix(fe.Name(), "_test.go")
}

func parsePackageFile(pd *pkgData, dir, name string, pkgSrc *strings.Builder) error {
	fp := filepath.Join(dir, name)

	src, err := os.ReadFile(fp)
	if err != nil {
		return err
	}

	pd.srcByFile[fp] = src
	pkgSrc.Write(src)
	pkgSrc.WriteByte('\n')

	f, err := parser.ParseFile(pd.fset, fp, src, parser.ParseComments)
	if err != nil {
		return fmt.Errorf("parse %s: %w", fp, err)
	}

	pd.srcByFileNoComments[fp] = blankComments(pd.fset, src, f.Comments)

	collectConsts(f, pd.consts, pd.selectorConsts, pd.intConsts)
	collectRouteMatcherFuncs(pd, f, src)
	collectNamedBodies(f, pd.namedBodies)

	return nil
}

// collectNamedBodies records every top-level func/method body and every
// package-level var composite-literal body in f, keyed by name -- the
// table chaseClaims (delegation.go) walks when a RouteMatcher body calls or
// indexes a name it doesn't itself define.
func collectNamedBodies(f *ast.File, out map[string]ast.Node) {
	for _, decl := range f.Decls {
		switch d := decl.(type) {
		case *ast.FuncDecl:
			if d.Body != nil {
				out[d.Name.Name] = d.Body
			}
		case *ast.GenDecl:
			if d.Tok == token.VAR {
				collectVarBodies(d, out)
			}
		}
	}
}

func collectVarBodies(gd *ast.GenDecl, out map[string]ast.Node) {
	for _, spec := range gd.Specs {
		vs, ok := spec.(*ast.ValueSpec)
		if !ok || len(vs.Names) != len(vs.Values) {
			continue
		}

		for i, name := range vs.Names {
			if lit, isCompositeLit := vs.Values[i].(*ast.CompositeLit); isCompositeLit {
				out[name.Name] = lit
			}
		}
	}
}

func collectRouteMatcherFuncs(pd *pkgData, f *ast.File, src []byte) {
	for _, decl := range f.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Recv == nil {
			continue
		}

		switch fn.Name.Name {
		case "RouteMatcher":
			pd.routeMatchers = append(pd.routeMatchers, fn)
		case "Handler":
			if fn.Body != nil {
				pd.handlerFuncs = append(pd.handlerFuncs, fn)
			}
		case "MatchPriority":
			if fn.Body != nil {
				pd.matchPriorityBody = bodyText(pd.fset, src, fn.Body)
			}
		}
	}
}

// extractSliceConsts finds every package-level "IDENT = []string{...}" var
// (optionally wrapped in sync.OnceValue) and resolves its elements to
// string values -- both plain quoted literals and, since a table like
// lambda's lambdaPathPrefixes lists every element as a bare package-const
// identifier rather than a literal (const lambdaPathPrefix = "/2015-03-31/
// functions"; var lambdaPathPrefixes = []string{lambdaPathPrefix, ...}),
// bare identifiers resolved against consts (the same package-wide
// string-const table collectConsts already built, passed in here since
// this text-based scan runs once at the end of parsePackage after every
// file's consts are collected).
func extractSliceConsts(pkgSrc string, consts map[string]string) map[string][]string {
	out := map[string][]string{}

	for _, m := range sliceLitRe.FindAllStringSubmatch(pkgSrc, -1) {
		elems := sliceElemsOf(m[2], consts)
		if len(elems) > 0 {
			out[m[1]] = elems
		}
	}

	return out
}

func sliceElemsOf(body string, consts map[string]string) []string {
	var elems []string

	for _, qm := range quotedRe.FindAllStringSubmatch(body, -1) {
		elems = append(elems, qm[1])
	}

	for tok := range strings.SplitSeq(body, ",") {
		ident := strings.TrimSpace(tok)
		if val, ok := consts[ident]; ok {
			elems = append(elems, val)
		}
	}

	return elems
}

func buildServiceInfos(pd *pkgData, name string, priority int) []svcInfo {
	var out []svcInfo

	for _, fn := range pd.routeMatchers {
		fp := pd.fset.Position(fn.Pos()).Filename

		body := bodyText(pd.fset, pd.srcByFile[fp], fn.Body)
		claims := dedupeClaims(chaseClaims(body, fn.Body, pd, pd.consts, pd.sliceConsts, 0, map[string]bool{}))

		if len(claims) == 0 {
			isQueryProtocol := queryProtocolContentTypeRe.MatchString(body) && queryProtocolVersionRe.MatchString(body)
			if isQueryProtocol {
				out = append(out, svcInfo{Dir: name, Priority: priority, Immune: true})
			}

			continue
		}

		evidence := isGuarded(fn, pd)

		out = append(out, svcInfo{
			Dir:           name,
			Priority:      priority,
			Guarded:       len(evidence) > 0,
			GuardEvidence: evidence,
			Claims:        claims,
		})
	}

	return out
}

// bodyText slices src down to node's source range. node is typically a
// *ast.BlockStmt (a func/method body) but can be any ast.Node -- chaseClaims
// also calls this for a package-level var composite-literal body.
func bodyText(fset *token.FileSet, src []byte, node ast.Node) string {
	start := fset.Position(node.Pos()).Offset
	end := fset.Position(node.End()).Offset

	if start < 0 || end > len(src) || start > end {
		return ""
	}

	return string(src[start:end])
}
