package stepfunctions_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/stepfunctions"
	"github.com/blackbirdworks/gopherstack/services/stepfunctions/asl"
)

func TestSDKIntegration_DocumentedServiceNamesAndPrefixes(t *testing.T) {
	t.Parallel()

	svc := stepfunctions.NewSDKIntegration(http.NotFoundHandler(), "us-east-1")

	tests := []struct {
		params     map[string]any
		name       string
		service    string
		action     string
		wantPrefix string
	}{
		{nil, "codeartifact", "codeartifact", "listDomains", "Codeartifact."},
		{map[string]any{"Scope": "REGIONAL"}, "wafv2", "wafv2", "listWebACLs", "Wafv2."},
		{nil, "workspaces", "workspaces", "describeWorkspaces", "WorkSpaces."},
		{nil, "config", "config", "describeConfigurationRecorders", "Config."},
		{nil, "costandusagereport", "costandusagereport", "describeReportDefinitions", "CostAndUsageReport."},
		{nil, "databasemigration", "databasemigration", "describeEndpoints", "DatabaseMigration."},
		{nil, "directory", "directory", "describeDirectories", "Directory."},
		{nil, "elasticsearch", "elasticsearch", "listDomainNames", "Elasticsearch."},
		{
			map[string]any{"ProductCode": "p"}, "marketplaceentitlement", "marketplaceentitlement", "getEntitlements",
			"MarketplaceEntitlement.",
		},
		{nil, "iotwireless", "iotwireless", "listDestinations", "IotWireless."},
		{nil, "fsx", "fsx", "describeFileSystems", "FSx."},
		{nil, "resiliencehub", "resiliencehub", "listApps", "Resiliencehub."},
		{nil, "module key still works", "configservice", "describeConfigurationRecorders", "Config."},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			call := asl.SDKCall{Service: tt.service, Action: tt.action, Params: tt.params}
			_, err := svc.SFNCallSDK(t.Context(), call)
			require.Error(t, err)

			fe, ok := err.(*asl.FailError) //nolint:errorlint // the adapter returns the concrete type
			require.True(t, ok, "%T", err)
			assert.NotEqual(t, "States.TaskFailed", fe.ErrCode, fe.Cause)
			assert.Contains(t, fe.ErrCode, tt.wantPrefix)
		})
	}
}
