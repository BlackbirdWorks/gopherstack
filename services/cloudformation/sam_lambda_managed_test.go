package cloudformation_test

import (
	"encoding/json/v2"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
	"github.com/blackbirdworks/gopherstack/services/cloudformation"
)

// The outputs under testdata/sam_lambda_managed were produced by running the aws-sam-translator
// (1.118.0) on the matching input.
func TestSAMLambdaManagedResources(t *testing.T) {
	t.Parallel()

	inputs, err := filepath.Glob("testdata/sam_lambda_managed/input/*.yaml")
	require.NoError(t, err)
	require.NotEmpty(t, inputs)

	for _, in := range inputs {
		name := strings.TrimSuffix(filepath.Base(in), ".yaml")

		t.Run(name, func(t *testing.T) {
			t.Parallel()

			body, readErr := os.ReadFile(in)
			require.NoError(t, readErr)

			wantRaw, readErr := os.ReadFile(filepath.Join("testdata/sam_lambda_managed/output", name+".json"))
			require.NoError(t, readErr)

			var want map[string]any
			require.NoError(t, json.Unmarshal(wantRaw, &want, jsonx.V1()))

			processed, perr := cloudformation.ProcessedTemplateBody(string(body), samGoldenRegion)
			require.NoError(t, perr)

			var doc map[string]any
			require.NoError(t, json.Unmarshal([]byte(processed), &doc, jsonx.V1()))

			got := normalizeSAMOutput(t, doc["Resources"].(map[string]any))
			exp := normalizeSAMOutput(t, want)
			require.Equal(t, resourceTypes(exp), resourceTypes(got), "logical ids and types")

			for id, r := range exp {
				assert.JSONEq(t, jsonString(t, r), jsonString(t, got[id]), id)
			}
		})
	}
}

func TestSAMLambdaManagedErrors(t *testing.T) {
	t.Parallel()

	const (
		head = "Transform: AWS::Serverless-2016-10-31\nResources:\n  R:\n"
		cp   = head + "    Type: AWS::Serverless::CapacityProvider\n    Properties:\n"
		nc   = head + "    Type: AWS::Serverless::NetworkConnector\n    Properties:\n"
		vpc  = "      VpcConfig: {SubnetIds: [a], SecurityGroupIds: [b], NetworkProtocol: %s}\n"
	)

	tests := []struct {
		name string
		body string
	}{
		{"cp unknown prop", cp + "      VpcConfig: {SubnetIds: [a]}\n      Bogus: 1\n"},
		{"cp subnets not list", cp + "      VpcConfig: {SubnetIds: a}\n"},
		{
			"cp types exclusive",
			cp + "      VpcConfig: {SubnetIds: [a]}\n      InstanceRequirements: {AllowedTypes: [a], ExcludedTypes: [b]}\n",
		},
		{"nc two compute types", nc + "      ComputeTypes: [MicroVm, WebFunction]\n" + fmt.Sprintf(vpc, "IPv4")},
		{"nc bad protocol", nc + fmt.Sprintf(vpc, "IPv6")},
		{"nc missing security groups", nc + "      VpcConfig: {SubnetIds: [a]}\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := cloudformation.ProcessedTemplateBody(tt.body, samGoldenRegion)
			require.ErrorIs(t, err, cloudformation.ErrSAMTransform)
		})
	}
}
