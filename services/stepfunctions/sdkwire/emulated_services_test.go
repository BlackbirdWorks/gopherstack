package sdkwire_test

import (
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/stepfunctions/sdkwire"
)

func TestEveryEmulatedServiceWithSDKClientIsServed(t *testing.T) {
	t.Parallel()

	sdkKey := map[string]string{
		"awsconfig": "configservice", "ce": "costexplorer", "cur": "costandusagereportservice",
		"dms": "databasemigrationservice", "elasticsearch": "elasticsearchservice", "elb": "elasticloadbalancing",
		"serverlessrepo": "serverlessapplicationrepository", "cognitoidp": "cognitoidentityprovider",
		"stepfunctions": "sfn", "elbv2": "elasticloadbalancingv2",
	}

	// Served through a linked SDK client rather than the wire registry.
	linked := map[string]bool{"s3": true}

	// Emulated services the schema wire layer cannot serve yet, each failing the request or response parity
	// tests against the real client, or having no usable SDK module.
	blocked := map[string]string{
		"cloudfront":              "legacy SDK: no payload or If-Match header bindings",
		"cloudfrontkeyvaluestore": "SDK sends no request without its ARN-derived endpoint",
		"glacier":                 "SDK adds X-Amz-Glacier-Version and tree-hash headers",
		"iotanalytics":            "legacy SDK: header and payload bindings",
		"s3tables":                "request and response differ from the SDK",
		"timestreamquery":         "SDK uses endpoint discovery",
		"timestreamwrite":         "SDK uses endpoint discovery",
		"bedrockagentcore":        "streaming response decode differs",
		"mediastoredata":          "streaming blob response decode differs",
		"s3control":               "legacy SDK: account-id host prefix and S3UserMetadata maps",
		"qldb":                    "pinned SDK ships no schemas and no legacy extractor",
		"qldbsession":             "pinned SDK ships no schemas and no legacy extractor",
		"cosmosdb":                "not an AWS service",
	}

	entries, err := os.ReadDir("../../")
	require.NoError(t, err)

	checked := 0

	for _, e := range entries {
		name := e.Name()
		if !e.IsDir() || hasAnyPrefix(name, "azure", "gcp", "oci") {
			continue
		}

		key := name
		if k, ok := sdkKey[name]; ok {
			key = k
		}

		if linked[key] || blocked[key] != "" {
			continue
		}

		checked++

		_, ok := sdkwire.Lookup(key)
		assert.True(t, ok, "service %q has no aws-sdk integration (key %q)", name, key)
	}

	assert.Greater(t, checked, 150)
}

func hasAnyPrefix(s string, prefixes ...string) bool {
	for _, p := range prefixes {
		if strings.HasPrefix(s, p) {
			return true
		}
	}

	return false
}
