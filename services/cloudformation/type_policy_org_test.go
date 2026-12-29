package cloudformation_test

import (
	"net/http"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	cfnsdk "github.com/aws/aws-sdk-go-v2/service/cloudformation"
	"github.com/aws/aws-sdk-go-v2/service/cloudformation/types"
	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	"github.com/blackbirdworks/gopherstack/pkgs/sdktest"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	"github.com/blackbirdworks/gopherstack/services/cloudformation"
	"github.com/blackbirdworks/gopherstack/services/organizations"
)

func orgTypePolicyClient(t *testing.T, backend *cloudformation.InMemoryBackend, accessKey string) *cfnsdk.Client {
	t.Helper()

	e := echo.New()
	e.Use(func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error {
			r := c.Request()
			c.SetRequest(r.WithContext(awsmeta.Set(r.Context(), awsmeta.FromRequest(r, rtTestRegion))))

			return next(c)
		}
	})

	registry := service.NewRegistry()
	require.NoError(t, registry.Register(cloudformation.NewHandler(backend)))
	e.Use(service.NewServiceRouter(registry).RouteHandler())

	return cfnsdk.NewFromConfig(aws.Config{
		Region:       rtTestRegion,
		BaseEndpoint: aws.String(sdktest.InMemoryEndpoint),
		HTTPClient:   sdktest.HandlerClient(http.HandlerFunc(e.ServeHTTP)),
		Credentials:  credentials.NewStaticCredentialsProvider(accessKey, "test", ""),
	})
}

func TestTypePolicyOrganization(t *testing.T) {
	t.Parallel()

	tests := []struct {
		cond     func(orgID string) map[string]any
		name     string
		caller   string
		wantCode string
		noOrg    bool
	}{
		{name: "management account", caller: awsmeta.DefaultAccount},
		{name: "member account", caller: "111122223333", wantCode: "AccessDenied"},
		{name: "no organization", caller: awsmeta.DefaultAccount, noOrg: true, wantCode: "AccessDenied"},
		{
			name: "own org id", caller: awsmeta.DefaultAccount,
			cond: func(id string) map[string]any {
				return map[string]any{"StringEquals": map[string]any{"aws:PrincipalOrgID": id}}
			},
		},
		{
			name: "foreign org id", caller: awsmeta.DefaultAccount, wantCode: "ValidationError",
			cond: func(string) map[string]any {
				return map[string]any{"StringEquals": map[string]any{"aws:PrincipalOrgID": "o-foreign0001"}}
			},
		},
		{
			name: "own org path", caller: awsmeta.DefaultAccount,
			cond: func(id string) map[string]any {
				return map[string]any{
					"ForAnyValue:StringLike": map[string]any{"aws:PrincipalOrgPaths": id + "/r-ab12/ou-ab12-x/*"},
				}
			},
		},
		{
			name: "foreign org path", caller: awsmeta.DefaultAccount, wantCode: "ValidationError",
			cond: func(string) map[string]any {
				return map[string]any{
					"ForAnyValue:StringLike": map[string]any{"aws:PrincipalOrgPaths": "o-foreign0001/r-ab12/*"},
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			org := organizations.NewInMemoryBackend(awsmeta.DefaultAccount, rtTestRegion)

			var orgID string

			if !tt.noOrg {
				o, _, err := org.CreateOrganization("ALL")
				require.NoError(t, err)

				orgID = o.ID
			}

			backend := cloudformation.NewInMemoryBackend()
			backend.SetOrganizationsDirectory(org)

			arn := registerPrivateType(t, orgTypePolicyClient(t, backend, awsmeta.DefaultAccount))
			client := orgTypePolicyClient(t, backend, tt.caller)

			doc := policyDoc(t, func(st map[string]any) {
				if tt.cond != nil {
					st["Principal"] = "*"
					st["Condition"] = tt.cond(orgID)
				}
			}, arn)

			in := &cfnsdk.PutTypePolicyInput{
				Type: types.RegistryTypeResource, TypeName: aws.String("MyOrg::Storage::Bucket"),
				PolicyDocument: aws.String(doc),
			}

			_, err := client.PutTypePolicy(t.Context(), in)
			if tt.wantCode != "" {
				require.Error(t, err)
				assert.Equal(t, tt.wantCode, apiCode(err))

				return
			}

			require.NoError(t, err)

			got, err := client.GetTypePolicy(t.Context(), &cfnsdk.GetTypePolicyInput{
				Type: types.RegistryTypeResource, TypeName: aws.String("MyOrg::Storage::Bucket"),
			})
			require.NoError(t, err)
			assert.Equal(t, orgID, aws.ToString(got.OrganizationId))
		})
	}
}
