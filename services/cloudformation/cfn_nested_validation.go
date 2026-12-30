package cloudformation

import (
	_ "embed"
	"encoding/json/v2"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
)

// nestedSchemas maps resource type -> property-type name ("" is the resource itself) -> property -> encoding,
// as written by cmd/cfnpropgen: a kind, "@Type", "[x]" or "{x}", with a trailing "!" when required.
type nestedSchemas map[string]map[string]map[string]string

//go:embed cfn_nested_property_schemas.json
var cfnNestedPropertySchemasJSON []byte

//nolint:gochecknoglobals // lazily populated cache of the embedded table
var (
	cfnNestedSchemas     nestedSchemas
	cfnNestedSchemasOnce sync.Once
)

func embeddedNestedSchemas() nestedSchemas {
	cfnNestedSchemasOnce.Do(func() {
		if err := json.Unmarshal(cfnNestedPropertySchemasJSON, &cfnNestedSchemas, jsonx.V1()); err != nil {
			panic("cloudformation: invalid embedded cfn_nested_property_schemas.json: " + err.Error())
		}
	})

	return cfnNestedSchemas
}

// nestedPropertyIssues walks props below the resource's top level and reports wrong kinds, keys the property
// type does not define and missing required keys, in the registry validator's wording.
func nestedPropertyIssues(tables map[string]map[string]string, props map[string]any) []string {
	var issues []string

	top := tables[""]

	for _, key := range sortedKeys(props) {
		if enc, ok := top[key]; ok {
			issues = walkNested(tables, "#/"+key, props[key], strings.TrimSuffix(enc, "!"), issues)
		}
	}

	return issues
}

func walkNested(tables map[string]map[string]string, path string, v any, enc string, issues []string) []string {
	if v == nil || isIntrinsicValue(v) {
		return issues
	}

	switch {
	case strings.HasPrefix(enc, "@"):
		return walkObject(tables, path, v, enc[1:], issues)
	case strings.HasPrefix(enc, "["):
		items, ok := v.([]any)
		if !ok {
			return append(issues, mismatchIssue(path, "JSONArray", v))
		}

		for i, item := range items {
			issues = walkNested(tables, path+"/"+strconv.Itoa(i), item, enc[1:len(enc)-1], issues)
		}

		return issues
	case strings.HasPrefix(enc, "{"):
		m, ok := v.(map[string]any)
		if !ok {
			return append(issues, mismatchIssue(path, "JSONObject", v))
		}

		for _, k := range sortedKeys(m) {
			issues = walkNested(tables, path+"/"+k, m[k], enc[1:len(enc)-1], issues)
		}

		return issues
	}

	if !propertyKindMatches(enc, v) {
		return append(issues, mismatchIssue(path, enc, v))
	}

	return issues
}

func walkObject(tables map[string]map[string]string, path string, v any, typeName string, issues []string) []string {
	obj, ok := v.(map[string]any)
	if !ok {
		return append(issues, mismatchIssue(path, "JSONObject", v))
	}

	def := tables[typeName]
	if len(def) == 0 {
		return issues
	}

	for _, k := range sortedKeys(obj) {
		enc, known := def[k]
		if !known {
			issues = append(issues, fmt.Sprintf("%s: extraneous key [%s] is not permitted", path, k))

			continue
		}

		issues = walkNested(tables, path+"/"+k, obj[k], strings.TrimSuffix(enc, "!"), issues)
	}

	for _, k := range sortedKeys(def) {
		if _, present := obj[k]; !present && strings.HasSuffix(def[k], "!") {
			issues = append(issues, fmt.Sprintf("%s: required key [%s] not found", path, k))
		}
	}

	return issues
}

func mismatchIssue(path, want string, v any) string {
	return fmt.Sprintf("%s: expected type: %s, found: %s", path, want, jsonTypeName(v))
}
