// Command smithyshim builds a patched copy of smithy-go and an alternate
// modfile that replaces smithy-go with it, fixing safeWriteToReadCloser.WriteTo
// (aws/smithy-go#719): it returns (0, io.EOF) once the body is closed, which
// net/http treats as a write failure and drops the connection mid-response.
// Test-time only (go's overlay refuses module-cache files); the modfile path is
// printed on stdout. Output lives in the user cache dir, outside the repo, so
// repo-walking guard tests never see the copy: `go test -modfile=$(go run ./cmd/smithyshim)`.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
)

const (
	smithyModule  = "github.com/aws/smithy-go"
	safeFileRel   = "transport/http/internal/io/safe.go"
	recvTypeName  = "safeWriteToReadCloser"
	methodName    = "WriteTo"
	goListFields  = 2
	dirPerm       = 0o750
	filePerm      = 0o600
	envShimOn     = "GOPHERSTACK_SMITHY_SHIM"
	fixedMsgShort = "smithy-go WriteTo already returns nil when closed"
)

var (
	errGoList   = errors.New("unexpected go list output")
	errNoModule = errors.New("not inside a Go module")
	errNotFound = errors.New("smithy-go safe.go no longer matches: expected " +
		"safeWriteToReadCloser.WriteTo to return (0, io.EOF) when closed; upstream changed, " +
		"review it and delete cmd/smithyshim and its Taskfile/ci.yml wiring if fixed")
	errAlreadyFixed = errors.New(fixedMsgShort + ": delete the shim " +
		"(cmd/smithyshim, its Taskfile.yml and ci.yml wiring)")
)

// rewriteWriteTo returns src with the closed-body `return 0, io.EOF` inside
// safeWriteToReadCloser.WriteTo replaced by `return 0, nil`. It returns
// errAlreadyFixed when that return is already nil and errNotFound when the
// function or the expected return cannot be located.
func rewriteWriteTo(src []byte) ([]byte, error) {
	fset := token.NewFileSet()

	file, err := parser.ParseFile(fset, "safe.go", src, parser.SkipObjectResolution)
	if err != nil {
		return nil, fmt.Errorf("parse safe.go: %w", err)
	}

	fn := findWriteTo(file)
	if fn == nil || fn.Body == nil {
		return nil, errNotFound
	}

	var target ast.Expr

	alreadyNil := false

	ast.Inspect(fn.Body, func(n ast.Node) bool {
		ret, ok := n.(*ast.ReturnStmt)
		if !ok || len(ret.Results) != 2 || !isZero(ret.Results[0]) {
			return true
		}

		switch {
		case isIOEOF(ret.Results[1]):
			if target == nil {
				target = ret.Results[1]
			}
		case isNil(ret.Results[1]):
			alreadyNil = true
		}

		return true
	})

	if target == nil {
		if alreadyNil {
			return nil, errAlreadyFixed
		}

		return nil, errNotFound
	}

	start := fset.Position(target.Pos()).Offset
	end := fset.Position(target.End()).Offset

	out := make([]byte, 0, len(src))
	out = append(out, src[:start]...)
	out = append(out, "nil"...)
	out = append(out, src[end:]...)

	return out, nil
}

func findWriteTo(file *ast.File) *ast.FuncDecl {
	for _, d := range file.Decls {
		fn, ok := d.(*ast.FuncDecl)
		if !ok || fn.Name.Name != methodName || fn.Recv == nil || len(fn.Recv.List) != 1 {
			continue
		}

		star, ok := fn.Recv.List[0].Type.(*ast.StarExpr)
		if !ok {
			continue
		}

		if id, isIdent := star.X.(*ast.Ident); isIdent && id.Name == recvTypeName {
			return fn
		}
	}

	return nil
}

func isZero(e ast.Expr) bool {
	lit, ok := e.(*ast.BasicLit)

	return ok && lit.Kind == token.INT && lit.Value == "0"
}

func isNil(e ast.Expr) bool {
	id, ok := e.(*ast.Ident)

	return ok && id.Name == "nil"
}

func isIOEOF(e ast.Expr) bool {
	sel, ok := e.(*ast.SelectorExpr)
	if !ok {
		return false
	}

	pkg, ok := sel.X.(*ast.Ident)

	return ok && pkg.Name == "io" && sel.Sel.Name == "EOF"
}

func smithyInfo() (string, string, error) {
	root, err := repoRoot()
	if err != nil {
		return "", "", err
	}

	out, err := exec.CommandContext( //nolint:gosec // fixed go list call; root comes from go env
		context.Background(), "go", "list", "-modfile="+filepath.Join(root, "go.mod"),
		"-m", "-f", "{{.Dir}}\n{{.Version}}", smithyModule).Output()
	if err != nil {
		return "", "", fmt.Errorf("resolve %s: %w", smithyModule, err)
	}

	parts := strings.Split(strings.TrimSpace(string(out)), "\n")
	if len(parts) != goListFields {
		return "", "", fmt.Errorf("%w: %q", errGoList, out)
	}

	return parts[0], parts[1], nil
}

func smithyDir() (string, error) {
	dir, _, err := smithyInfo()

	return dir, err
}

func repoRoot() (string, error) {
	out, err := exec.CommandContext(context.Background(), "go", "env", "GOMOD").Output()
	if err != nil {
		return "", fmt.Errorf("go env GOMOD: %w", err)
	}

	mod := strings.TrimSpace(string(out))
	if mod == "" || mod == os.DevNull {
		return "", errNoModule
	}

	return filepath.Dir(mod), nil
}

// writeAtomic writes data via temp file + rename, skipping identical content
// so concurrent runs and the build cache see stable bytes.
func writeAtomic(path string, data []byte) error {
	if cur, err := os.ReadFile(path); err == nil && bytes.Equal(cur, data) {
		return nil
	}

	tmp, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".*.tmp")
	if err != nil {
		return fmt.Errorf("create temp: %w", err)
	}

	defer func() { _ = os.Remove(tmp.Name()) }()

	if _, err = tmp.Write(data); err != nil {
		_ = tmp.Close()

		return fmt.Errorf("write temp: %w", err)
	}

	if err = tmp.Close(); err != nil {
		return fmt.Errorf("close temp: %w", err)
	}

	if err = os.Chmod(tmp.Name(), filePerm); err != nil {
		return fmt.Errorf("chmod temp: %w", err)
	}

	if err = os.Rename(tmp.Name(), path); err != nil {
		return fmt.Errorf("rename temp: %w", err)
	}

	return nil
}

// buildCopy materialises the patched module copy at dst, keyed by version so an
// up-to-date copy is reused; it builds in a temp dir and renames into place.
func buildCopy(srcDir, dst string, patched []byte) error {
	have := filepath.Join(dst, filepath.FromSlash(safeFileRel))
	if cur, err := os.ReadFile(have); err == nil && bytes.Equal(cur, patched) {
		return nil
	}

	tmp, err := os.MkdirTemp(filepath.Dir(dst), "copy.*.tmp")
	if err != nil {
		return fmt.Errorf("mkdir temp: %w", err)
	}

	defer func() { _ = os.RemoveAll(tmp) }()

	if err = os.CopyFS(tmp, os.DirFS(srcDir)); err != nil {
		return fmt.Errorf("copy %s: %w", srcDir, err)
	}

	target := filepath.Join(tmp, filepath.FromSlash(safeFileRel))
	if err = os.Remove(target); err != nil {
		return fmt.Errorf("remove copied safe.go: %w", err)
	}

	//nolint:gosec // target is under our own MkdirTemp dir
	if err = os.WriteFile(target, patched, filePerm); err != nil {
		return fmt.Errorf("write patched file: %w", err)
	}

	_ = os.RemoveAll(dst)

	if err = os.Rename(tmp, dst); err != nil {
		if cur, rerr := os.ReadFile(have); rerr == nil && bytes.Equal(cur, patched) {
			return nil
		}

		return fmt.Errorf("rename copy: %w", err)
	}

	return nil
}

func run() (string, error) {
	dir, version, err := smithyInfo()
	if err != nil {
		return "", err
	}

	src, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(safeFileRel)))
	if err != nil {
		return "", fmt.Errorf("read safe.go: %w", err)
	}

	root, err := repoRoot()
	if err != nil {
		return "", err
	}

	goMod, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		return "", err
	}

	goSum, err := os.ReadFile(filepath.Join(root, "go.sum"))
	if err != nil {
		return "", err
	}

	cache, err := os.UserCacheDir()
	if err != nil {
		return "", fmt.Errorf("user cache dir: %w", err)
	}

	sum := sha256.Sum256([]byte(root))
	outDir := filepath.Join(cache, "gopherstack", "smithyshim", hex.EncodeToString(sum[:6]))
	if err = os.MkdirAll(outDir, dirPerm); err != nil {
		return "", fmt.Errorf("mkdir %s: %w", outDir, err)
	}

	patched, err := rewriteWriteTo(src)

	switch {
	case errors.Is(err, errAlreadyFixed):
		fmt.Fprintln(os.Stderr, "smithyshim: "+fixedMsgShort+"; shim no longer needed, emitting unpatched modfile")

		patched = src
	case err != nil:
		return "", err
	}

	copyDir := filepath.Join(outDir, "smithy-go-"+version)
	if err = buildCopy(dir, copyDir, patched); err != nil {
		return "", err
	}

	mod := append(
		bytes.TrimRight(goMod, "\n"),
		[]byte("\n\nreplace "+smithyModule+" => "+strconv.Quote(copyDir)+"\n")...)

	modPath := filepath.Join(outDir, "go.mod")
	if err = writeAtomic(filepath.Join(outDir, "go.sum"), goSum); err != nil {
		return "", err
	}

	return modPath, writeAtomic(modPath, mod)
}

func main() {
	path, err := run()
	if err != nil {
		fmt.Fprintln(os.Stderr, "smithyshim:", err)
		os.Exit(1)
	}

	fmt.Fprintln(os.Stdout, path)
}
