package app

import (
	"fmt"
	"reflect"
	"regexp"
	"strings"

	"github.com/blackbirdworks/gopherstack/pkgs/service"
)

const (
	fingerprintMaxDepth = 6
	servicesPathSegment = "/gopherstack/services/"
	internalPathSegment = "/gopherstack/internal/"
)

var (
	typePathPrefix = regexp.MustCompile(`[\w.\-]+/`)
	typeQualifier  = regexp.MustCompile(`\b\w+\.`)
)

// typeLabel names a type without its package so adapters can move packages
// without changing the golden.
func typeLabel(t reflect.Type) string {
	var prefix strings.Builder

	for t.Kind() == reflect.Pointer {
		prefix.WriteByte('*')

		t = t.Elem()
	}

	name := t.Name()
	if name == "" {
		name = t.Kind().String()
	}

	name = typePathPrefix.ReplaceAllString(name, "")
	name = typeQualifier.ReplaceAllString(name, "")

	if _, svc, ok := strings.Cut(t.PkgPath(), servicesPathSegment); ok {
		name = svc + "." + name
	}

	return prefix.String() + name
}

// ownedType reports whether t is a struct defined in this module's services or
// internal packages: the only types whose fields are walked.
func ownedType(t reflect.Type) bool {
	if t.Kind() != reflect.Struct {
		return false
	}

	p := t.PkgPath()

	return strings.Contains(p, servicesPathSegment) || strings.Contains(p, internalPathSegment)
}

type fingerprinter struct {
	seen  map[string]bool
	root  string
	lines []string
}

// walkable limits descent to the root service's own package tree and to
// internal/ adapters; another service's backend is recorded but not entered.
func (f *fingerprinter) walkable(t reflect.Type) bool {
	if t.Kind() == reflect.Struct && t.PkgPath() == "sync/atomic" {
		return true
	}

	own := t.PkgPath() == f.root || strings.HasPrefix(t.PkgPath(), f.root+"/")

	return ownedType(t) && (own || strings.Contains(t.PkgPath(), internalPathSegment))
}

func (f *fingerprinter) emit(path, kind, detail string) {
	f.lines = append(f.lines, path+"\t"+kind+"\t"+detail)
}

func (f *fingerprinter) walkStruct(path string, v reflect.Value, depth int) {
	if depth > fingerprintMaxDepth {
		return
	}

	t := v.Type()
	for i := range t.NumField() {
		f.field(path+"."+t.Field(i).Name, v.Field(i), depth)
	}
}

func (f *fingerprinter) field(path string, v reflect.Value, depth int) {
	switch v.Kind() {
	case reflect.Func:
		f.emit(path, "func", setOrNil(v.IsNil()))
	case reflect.UnsafePointer:
		f.emit(path, "unsafe", setOrNil(v.IsNil()))
	case reflect.Interface:
		f.iface(path, v, depth)
	case reflect.Pointer:
		f.pointer(path, v, depth)
	case reflect.Struct:
		if f.walkable(v.Type()) {
			f.walkStruct(path, v, depth+1)
		}
	case reflect.Map, reflect.Slice:
		if v.Len() > 0 {
			f.emit(path, v.Kind().String(), "nonempty")
		}
	default:
	}
}

func (f *fingerprinter) iface(path string, v reflect.Value, depth int) {
	if v.IsNil() {
		f.emit(path, "iface", "nil")

		return
	}

	dyn := v.Elem()
	f.emit(path, "iface", "set "+typeLabel(dyn.Type()))
	f.descend(path, dyn, depth)
}

func (f *fingerprinter) pointer(path string, v reflect.Value, depth int) {
	if !ownedType(v.Type().Elem()) {
		return
	}

	if v.IsNil() {
		f.emit(path, "ptr", "nil "+typeLabel(v.Type()))

		return
	}

	f.emit(path, "ptr", "set "+typeLabel(v.Type()))
	f.descend(path, v, depth)
}

func (f *fingerprinter) descend(path string, v reflect.Value, depth int) {
	if v.Kind() == reflect.Pointer {
		if v.IsNil() || !f.walkable(v.Type().Elem()) {
			return
		}

		key := fmt.Sprintf("%p/%s", v.UnsafePointer(), v.Type())
		if f.seen[key] {
			return
		}

		f.seen[key] = true
		f.walkStruct(path, v.Elem(), depth+1)

		return
	}

	if f.walkable(v.Type()) {
		f.walkStruct(path, v, depth+1)
	}
}

func setOrNil(isNil bool) string {
	if isNil {
		return "nil"
	}

	return "set"
}

// wiringFingerprint lists, for one service, which injected hooks and
// dependencies are populated and with what dynamic type.
func wiringFingerprint(svc service.Registerable) []string {
	root := reflect.ValueOf(svc)
	f := &fingerprinter{seen: map[string]bool{}, root: rootPackage(root.Type())}
	f.emit(svc.Name(), "root", typeLabel(root.Type()))
	f.descend(svc.Name(), root, 0)

	return f.lines
}

func rootPackage(t reflect.Type) string {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}

	return t.PkgPath()
}
