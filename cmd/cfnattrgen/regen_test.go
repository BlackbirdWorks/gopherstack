package main

import (
	"encoding/json/v2"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
)

const (
	fixtureSpecPath            = "testdata/cfn_resource_spec.json"
	cloudformationSrcDir       = "../../services/cloudformation"
	committedTablePath         = "../../services/cloudformation/cfn_attributes.json"
	knownTypesPath             = "testdata/cfn_known_types.json"
	committedResourceTypesPath = "../../services/cloudformation/cfn_resource_types.json"
	committedTypesPath         = "../../services/cloudformation/cfn_provisionable_types.json"
)

// TestGeneratedTableUpToDate guards gopherstack-erj2j: regenerating from the
// committed spec fixture and the current services/cloudformation source must
// reproduce services/cloudformation/cfn_attributes.json byte-for-byte. A
// mismatch means someone added a resTypeXxx constant (or the fixture
// changed) without running `task cfn-attrs-gen`, so coverage silently
// drifted from what the source now supports.
func TestGeneratedTableUpToDate(t *testing.T) {
	t.Parallel()

	spec, err := loadSpec(fixtureSpecPath)
	require.NoError(t, err)

	files, err := parseDir(cloudformationSrcDir)
	require.NoError(t, err)

	supportedTypes := collectResourceTypeConsts(files)
	require.NotEmpty(t, supportedTypes, "expected to find resTypeXxx constants in %s", cloudformationSrcDir)

	table := buildTable(spec, supportedTypes)

	got, err := renderJSON(table)
	require.NoError(t, err)

	want, err := os.ReadFile(committedTablePath)
	require.NoError(t, err)

	assert.Equal(t, string(want), string(got),
		"cfn_attributes.json is stale -- run `task cfn-attrs-gen` and commit the result")
}

// TestBuildTable_CoversEverySupportedSpecType asserts buildTable never drops
// a type the provisioner supports (a declared resTypeXxx constant) once the
// spec documents a non-empty Attributes set for it -- the exact regression
// class that shrank coverage from 97 to 59 types before this fix.
func TestBuildTable_CoversEverySupportedSpecType(t *testing.T) {
	t.Parallel()

	spec, err := loadSpec(fixtureSpecPath)
	require.NoError(t, err)

	files, err := parseDir(cloudformationSrcDir)
	require.NoError(t, err)

	supportedTypes := collectResourceTypeConsts(files)
	table := buildTable(spec, supportedTypes)

	for value := range supportedTypes {
		rt, inSpec := spec.ResourceTypes[value]
		if !inSpec || len(rt.Attributes) == 0 {
			continue
		}

		assert.Contains(t, table, value, "supported type documented in the spec must be in the table")
	}
}

func TestRenderJSON_Deterministic(t *testing.T) {
	t.Parallel()

	table := map[string][]string{
		"AWS::S3::Bucket": {"Arn", "DomainName"},
		"AWS::SNS::Topic": {"TopicArn"},
	}

	first, err := renderJSON(table)
	require.NoError(t, err)

	second, err := renderJSON(table)
	require.NoError(t, err)

	assert.Equal(t, first, second)

	var roundTrip map[string][]string
	require.NoError(t, json.Unmarshal(first, &roundTrip, jsonx.V1()))
	assert.Equal(t, table, roundTrip)
}

// TestGeneratedResourceTypesUpToDate guards the unrecognized resource-type check.
func TestGeneratedResourceTypesUpToDate(t *testing.T) {
	t.Parallel()

	files, err := parseDir(cloudformationSrcDir)
	require.NoError(t, err)

	spec, err := loadSpec(fixtureSpecPath)
	require.NoError(t, err)

	out := filepath.Join(t.TempDir(), "types.json")
	require.NoError(t, writeResourceTypes(files, spec, knownTypesPath, out))

	got, err := os.ReadFile(out)
	require.NoError(t, err)

	want, err := os.ReadFile(committedResourceTypesPath)
	require.NoError(t, err)

	assert.Equal(t, string(want), string(got),
		"cfn_resource_types.json is stale -- run `task cfn-attrs-gen` and commit the result")
}

// TestGeneratedProvisionableTypesUpToDate guards the Cloud Control type list.
func TestGeneratedProvisionableTypesUpToDate(t *testing.T) {
	t.Parallel()

	files, err := parseDir(cloudformationSrcDir)
	require.NoError(t, err)

	got, err := renderServices(buildProvisionableTypes(collectResourceTypeLiterals(files)))
	require.NoError(t, err)

	want, err := os.ReadFile(committedTypesPath)
	require.NoError(t, err)

	assert.Equal(t, string(want), string(got),
		"cfn_provisionable_types.json is stale -- run `task cfn-attrs-gen` and commit the result")
}

// TestResourceTypesCoverLegacySpecAndProvisioner keeps the exact-name type check from rejecting a type the
// committed legacy spec or the provisioner knows.
func TestResourceTypesCoverLegacySpecAndProvisioner(t *testing.T) {
	t.Parallel()

	spec, err := loadSpec(fixtureSpecPath)
	require.NoError(t, err)

	files, err := parseDir(cloudformationSrcDir)
	require.NoError(t, err)

	committed, err := readNameList(committedResourceTypesPath)
	require.NoError(t, err)

	have := make(map[string]struct{}, len(committed))
	for _, n := range committed {
		have[n] = struct{}{}
	}

	tests := []struct {
		name  string
		types []string
	}{
		{name: "legacy spec", types: slices.Collect(maps.Keys(spec.ResourceTypes))},
		{name: "provisioner", types: buildProvisionableTypes(collectResourceTypeLiterals(files))},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var missing []string

			for _, n := range tt.types {
				if _, ok := have[n]; !ok {
					missing = append(missing, n)
				}
			}

			assert.Empty(t, missing)
		})
	}
}
