package securityhub_test

import (
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	securityhubsdk "github.com/aws/aws-sdk-go-v2/service/securityhub"
	types "github.com/aws/aws-sdk-go-v2/service/securityhub/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/securityhub"
)

var errNoUnit = errors.New("no such unit")

type fakeOrgs struct{ units map[string][]string }

func (f fakeOrgs) OrganizationID() (string, error) { return "o-abcd1234567890", nil }

func (f fakeOrgs) RootID() (string, error) { return "r-root", nil }

func (f fakeOrgs) AccountsUnder(parent string) ([]string, error) {
	accts, ok := f.units[parent]
	if !ok {
		return nil, errNoUnit
	}

	return accts, nil
}

func scopedSoftwareClient(t *testing.T) *securityhubsdk.Client {
	t.Helper()

	backend := securityhub.NewInMemoryBackend("000000000000", "us-east-1")
	backend.SetOrgDirectory(fakeOrgs{units: map[string][]string{
		"ou-aaaa-11111111": {"111111111111"},
		"ou-aaaa-22222222": {"222222222222"},
		"r-root":           {"111111111111", "222222222222"},
	}})

	client := newTestSecurityHubClient(t, securityhub.NewHandler(backend))
	_, err := client.EnableSecurityHub(t.Context(), &securityhubsdk.EnableSecurityHubInput{
		EnableDefaultStandards: aws.Bool(false),
	})
	require.NoError(t, err)

	for _, f := range []struct{ id, account, pkg string }{
		{"f-1", "111111111111", "openssl"}, {"f-2", "222222222222", "zlib"},
	} {
		_, err = client.BatchImportFindings(t.Context(), &securityhubsdk.BatchImportFindingsInput{
			Findings: []types.AwsSecurityFinding{{
				SchemaVersion: aws.String("2018-10-08"), Id: aws.String(f.id),
				ProductArn:  aws.String("arn:aws:securityhub:us-east-1:000000000000:product/000000000000/default"),
				GeneratorId: aws.String("g"), AwsAccountId: aws.String(f.account),
				Types:     []string{"Software and Configuration Checks"},
				CreatedAt: aws.String("2026-01-01T00:00:00.000Z"), UpdatedAt: aws.String("2026-01-01T00:00:00.000Z"),
				Severity: &types.Severity{Label: types.SeverityLabelHigh}, Title: aws.String("t"),
				Description: aws.String("d"),
				Resources:   []types.Resource{{Type: aws.String("AwsEc2Instance"), Id: aws.String("i-" + f.id)}},
				Vulnerabilities: []types.Vulnerability{{
					Id: aws.String("CVE-2026-0001"),
					VulnerablePackages: []types.SoftwarePackage{{
						Name: aws.String(f.pkg), Version: aws.String("1"), PackageManager: aws.String("OS"),
					}},
				}},
			}},
		})
		require.NoError(t, err)
	}

	return client
}

func TestOrganizationScopes(t *testing.T) {
	t.Parallel()

	unit := func(ids ...string) *types.SoftwareScopes {
		s := &types.SoftwareScopes{}
		for _, id := range ids {
			s.AwsOrganizations = append(
				s.AwsOrganizations,
				types.AwsOrganizationScope{OrganizationalUnitId: aws.String(id)},
			)
		}

		return s
	}

	tests := []struct {
		scopes  *types.SoftwareScopes
		name    string
		want    []string
		wantErr bool
	}{
		{name: "unscoped", want: []string{"openssl", "zlib"}},
		{name: "one unit", scopes: unit("ou-aaaa-11111111"), want: []string{"openssl"}},
		{name: "two units or", scopes: unit("ou-aaaa-11111111", "ou-aaaa-22222222"), want: []string{"openssl", "zlib"}},
		{name: "whole org", scopes: &types.SoftwareScopes{AwsOrganizations: []types.AwsOrganizationScope{
			{OrganizationId: aws.String("o-abcd1234567890")},
		}}, want: []string{"openssl", "zlib"}},
		{name: "unknown unit", scopes: unit("ou-aaaa-99999999"), wantErr: true},
		{name: "foreign org", scopes: &types.SoftwareScopes{AwsOrganizations: []types.AwsOrganizationScope{
			{OrganizationId: aws.String("o-other")},
		}}, wantErr: true},
		{name: "mixed", scopes: &types.SoftwareScopes{AwsOrganizations: []types.AwsOrganizationScope{
			{OrganizationId: aws.String("o-abcd1234567890")}, {OrganizationalUnitId: aws.String("ou-aaaa-11111111")},
		}}, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := scopedSoftwareClient(t)

			list, err := client.GetSoftwareV2(t.Context(), &securityhubsdk.GetSoftwareV2Input{Scopes: tt.scopes})
			stats, sErr := client.GetSoftwareStatisticsV2(t.Context(), &securityhubsdk.GetSoftwareStatisticsV2Input{
				Scopes: tt.scopes,
				GroupByRules: []types.SoftwareGroupByRule{{
					GroupByField: types.SoftwareGroupByFieldPackageName,
				}},
			})

			resScopes := (*types.ResourceScopes)(tt.scopes)
			res, rErr := client.GetResourcesV2(t.Context(), &securityhubsdk.GetResourcesV2Input{Scopes: resScopes})

			if tt.wantErr {
				require.Error(t, err)
				require.Error(t, sErr)
				require.Error(t, rErr)

				return
			}

			require.NoError(t, rErr)
			assert.Len(t, res.Resources, len(tt.want))

			found, fErr := client.GetFindingsV2(t.Context(), &securityhubsdk.GetFindingsV2Input{
				Scopes: (*types.FindingScopes)(tt.scopes),
			})
			require.NoError(t, fErr)
			assert.Len(t, found.Findings, len(tt.want))

			require.NoError(t, err)
			require.NoError(t, sErr)

			got := make([]string, 0, len(list.Software))
			for _, s := range list.Software {
				got = append(got, aws.ToString(s.PackageName))
			}

			assert.ElementsMatch(t, tt.want, got)
			require.Len(t, stats.GroupByResults, 1)
			assert.Len(t, stats.GroupByResults[0].GroupByValues, len(tt.want))
		})
	}
}
