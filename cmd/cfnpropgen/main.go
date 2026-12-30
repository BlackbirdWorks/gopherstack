// Command cfnpropgen builds services/cloudformation/cfn_property_schemas.json
// from the official CloudFormation resource specification (PrimitiveType/Type
// per property). Only types listed in -types (the provisionable set) are kept.
//
//	go run ./cmd/cfnpropgen -spec <full-spec.json> \
//	  -types services/cloudformation/cfn_provisionable_types.json \
//	  -out services/cloudformation/cfn_property_schemas.json
package main

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"flag"
	"fmt"
	"os"
	"slices"

	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
)

type propertySpec struct {
	PrimitiveType     string `json:"PrimitiveType"`
	Type              string `json:"Type"`
	ItemType          string `json:"ItemType"`
	PrimitiveItemType string `json:"PrimitiveItemType"`
	Required          bool   `json:"Required"`
}

type resourceTypeSpec struct {
	Properties map[string]propertySpec `json:"Properties"`
}

type resourceSpec struct {
	ResourceTypes map[string]resourceTypeSpec `json:"ResourceTypes"`
	PropertyTypes map[string]resourceTypeSpec `json:"PropertyTypes"`
}

func main() {
	specPath := flag.String("spec", "", "full CloudFormation resource specification JSON")
	typesPath := flag.String("types", "", "JSON array of resource types to include")
	outPath := flag.String("out", "", "output schema JSON")
	reqPath := flag.String("required-out", "", "output required-properties JSON (optional)")
	nestedPath := flag.String("nested-out", "", "output nested property type schema JSON (optional)")
	flag.Parse()

	if *specPath == "" || *typesPath == "" || *outPath == "" {
		fmt.Fprintln(os.Stderr, "usage: cfnpropgen -spec <spec.json> -types <types.json> -out <out.json>")
		os.Exit(1)
	}

	if err := run(*specPath, *typesPath, *outPath, *reqPath, *nestedPath); err != nil {
		fmt.Fprintln(os.Stderr, "cfnpropgen:", err)
		os.Exit(1)
	}
}

func readJSON(path string, v any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}

	return json.Unmarshal(data, v, jsonx.V1())
}

func run(specPath, typesPath, outPath, reqPath, nestedPath string) error {
	var spec resourceSpec
	if err := readJSON(specPath, &spec); err != nil {
		return fmt.Errorf("load spec: %w", err)
	}

	var types []string
	if err := readJSON(typesPath, &types); err != nil {
		return fmt.Errorf("load types: %w", err)
	}

	out, err := json.Marshal(
		buildSchemas(&spec, types),
		jsonx.V1(),
		jsontext.Multiline(true),
		jsontext.WithIndent("  "),
	)
	if err != nil {
		return fmt.Errorf("render: %w", err)
	}

	if err = os.WriteFile(outPath, append(out, '\n'), 0o600); err != nil {
		return err
	}

	if nestedPath != "" {
		nested, nerr := json.Marshal(buildNested(&spec, types), jsonx.V1())
		if nerr != nil {
			return fmt.Errorf("render nested: %w", nerr)
		}

		if err = os.WriteFile(nestedPath, append(nested, '\n'), 0o600); err != nil {
			return err
		}
	}

	if reqPath == "" {
		return nil
	}

	req, err := json.Marshal(
		buildRequired(&spec, types),
		jsonx.V1(),
		jsontext.Multiline(true),
		jsontext.WithIndent("  "),
	)
	if err != nil {
		return fmt.Errorf("render required: %w", err)
	}

	return os.WriteFile(reqPath, append(req, '\n'), 0o600)
}

// registryRequired are required keys the registry schema enforces but the
// legacy spec leaves optional (metric-math alarms in the spec).
var registryRequired = map[string][]string{ //nolint:gochecknoglobals // static table
	"AWS::CloudWatch::Alarm": {"ComparisonOperator", "EvaluationPeriods"},
}

// registryOptional are spec-required keys the registry schema does not require.
var registryOptional = map[string][]string{ //nolint:gochecknoglobals // static table
	"AWS::SageMaker::Workteam": {"Description"},
}

// buildRequired lists each type's spec-required properties, sorted.
func buildRequired(spec *resourceSpec, types []string) map[string][]string {
	out := map[string][]string{}

	for _, name := range types {
		req := slices.Clone(registryRequired[name])

		for prop, ps := range spec.ResourceTypes[name].Properties {
			if ps.Required && !slices.Contains(registryOptional[name], prop) {
				req = append(req, prop)
			}
		}

		if len(req) > 0 {
			slices.Sort(req)

			req = slices.Compact(req)

			out[name] = req
		}
	}

	return out
}

// buildSchemas keeps a type only when the spec documents its Properties.
func buildSchemas(spec *resourceSpec, types []string) map[string]map[string]string {
	out := make(map[string]map[string]string, len(types))

	for _, name := range types {
		rt, ok := spec.ResourceTypes[name]
		if !ok || len(rt.Properties) == 0 {
			continue
		}

		props := make(map[string]string, len(rt.Properties))
		for prop, ps := range rt.Properties {
			props[prop] = kindOf(ps)
		}

		out[name] = props
	}

	return out
}

// kindOf maps a spec property to the kind vocabulary the validator reads.
func kindOf(ps propertySpec) string {
	switch ps.PrimitiveType {
	case "String", "Timestamp":
		return "string"
	case "Integer", "Long", "Double":
		return "number"
	case "Boolean":
		return "boolean"
	case "Json":
		return kindAnyName
	}

	switch ps.Type {
	case typeList:
		return "list"
	case typeMap:
		return "map"
	case "":
		return kindAnyName
	}

	return "map"
}

const (
	kindAnyName = "any"
	typeList    = "List"
	typeMap     = "Map"
)

// buildNested maps each type to its property-type tables: "" holds the
// resource's own properties and every other key a nested property type. A
// property value is a kind ("string", "number", "boolean", "any"), "@Type" for
// a nested object, "[x]" for a list and "{x}" for a map of x; a trailing "!"
// marks it required.
func buildNested(spec *resourceSpec, types []string) map[string]map[string]map[string]string {
	out := map[string]map[string]map[string]string{}

	for _, name := range types {
		rt, ok := spec.ResourceTypes[name]
		if !ok || len(rt.Properties) == 0 {
			continue
		}

		tables := map[string]map[string]string{"": encodeProps(rt.Properties)}

		pending := nestedRefs(rt.Properties, nil)
		for len(pending) > 0 {
			ref := pending[0]
			pending = pending[1:]

			if _, done := tables[ref]; done {
				continue
			}

			pt, found := spec.PropertyTypes[name+"."+ref]
			if !found {
				pt, found = spec.PropertyTypes[ref]
			}

			if !found {
				continue
			}

			tables[ref] = encodeProps(pt.Properties)
			pending = nestedRefs(pt.Properties, pending)
		}

		out[name] = tables
	}

	return out
}

func nestedRefs(props map[string]propertySpec, acc []string) []string {
	for _, ps := range props {
		switch {
		case ps.ItemType != "":
			acc = append(acc, ps.ItemType)
		case ps.PrimitiveType == "" && ps.Type != "" && ps.Type != typeList && ps.Type != typeMap:
			acc = append(acc, ps.Type)
		}
	}

	slices.Sort(acc)

	return slices.Compact(acc)
}

func encodeProps(props map[string]propertySpec) map[string]string {
	out := make(map[string]string, len(props))

	for name, ps := range props {
		enc := encodeProp(ps)
		if ps.Required {
			enc += "!"
		}

		out[name] = enc
	}

	return out
}

func encodeProp(ps propertySpec) string {
	item := func() string {
		if ps.ItemType != "" {
			return "@" + ps.ItemType
		}

		return kindOf(propertySpec{PrimitiveType: ps.PrimitiveItemType})
	}

	switch {
	case ps.PrimitiveType != "":
		return kindOf(ps)
	case ps.Type == typeList:
		return "[" + item() + "]"
	case ps.Type == typeMap:
		return "{" + item() + "}"
	case ps.Type != "":
		return "@" + ps.Type
	}

	return kindAnyName
}
