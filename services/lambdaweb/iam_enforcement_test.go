package lambdaweb_test

import (
	"errors"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscfg "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	lwsdk "github.com/aws/aws-sdk-go-v2/service/lambdaweb"
	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	"github.com/blackbirdworks/gopherstack/pkgs/config"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	"github.com/blackbirdworks/gopherstack/services/iam"
	"github.com/blackbirdworks/gopherstack/services/lambdaweb"
)

var errNoSuchKey = errors.New("no such key")

type policyBackend struct {
	users map[string][]string
}

func (p *policyBackend) GetUserByAccessKeyID(key string) (*iam.User, error) {
	if _, ok := p.users[key]; !ok {
		return nil, errNoSuchKey
	}

	return &iam.User{UserName: key, Arn: "arn:aws:iam::" + testAccountID + ":user/" + key}, nil
}

func (p *policyBackend) GetPoliciesForUser(name string) ([]string, error) { return p.users[name], nil }
func (p *policyBackend) GetPoliciesForRole(string) ([]string, error)      { return nil, nil }

const (
	roleARN = "arn:aws:iam::" + testAccountID + ":role/web"
	keyARN  = "arn:aws:kms:us-east-1:" + testAccountID + ":key/abc"
)

func allow(actions string, resources string) string {
	return `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":` + actions +
		`,"Resource":` + resources + `}]}`
}

func TestIAMEnforcement_CreateChecksDependentPermissions(t *testing.T) {
	t.Parallel()

	create := allow(`"lambda:CreateWebFunction"`, `"*"`)

	tests := []struct {
		name     string
		code     string
		policies []string
		withKey  bool
	}{
		{name: "no lambda permission", code: "AccessDeniedException"},
		{name: "create alone", policies: []string{create}, code: "AccessDeniedException"},
		{
			name:     "no s3 read",
			policies: []string{create, allow(`"iam:PassRole"`, `"`+roleARN+`"`)},
			code:     "AccessDeniedException",
		},
		{
			name: "pass role and read code",
			policies: []string{
				create, allow(`"iam:PassRole"`, `"`+roleARN+`"`),
				allow(`["s3:GetObject","s3:GetObjectVersion"]`, `"arn:aws:s3:::code/*"`),
			},
		},
		{
			name: "pass role conditioned on lambda",
			policies: []string{
				create, passRoleToLambda(roleARN),
				allow(`["s3:GetObject","s3:GetObjectVersion"]`, `"arn:aws:s3:::code/*"`),
			},
		},
		{
			name: "key needs kms permissions",
			policies: []string{
				create, allow(`"iam:PassRole"`, `"`+roleARN+`"`),
				allow(`["s3:GetObject","s3:GetObjectVersion"]`, `"arn:aws:s3:::code/*"`),
			},
			withKey: true, code: "AccessDeniedException",
		},
		{
			name: "key with kms permissions",
			policies: []string{
				create, allow(`"iam:PassRole"`, `"`+roleARN+`"`),
				allow(`["s3:GetObject","s3:GetObjectVersion"]`, `"arn:aws:s3:::code/*"`),
				allow(`["kms:DescribeKey","kms:GenerateDataKey","kms:Decrypt"]`, `"`+keyARN+`"`),
			},
			withKey: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			_, srv := enforcedServer(t, map[string][]string{"deployer": tc.policies})
			client := enforcedClient(t, srv.URL, "deployer")

			rc := revisionConfig()
			if tc.withKey {
				rc.KmsKeyArn = aws.String(keyARN)
			}

			rc.ServiceConfig.ExecutionRoleArn = aws.String(roleARN)

			_, err := client.CreateWebFunction(t.Context(), &lwsdk.CreateWebFunctionInput{
				FunctionName: aws.String("app"), RevisionConfig: rc, EndpointConfig: endpointConfig(),
			})

			if tc.code == "" {
				require.NoError(t, err)

				return
			}

			assertAPIErrorCode(t, err, tc.code)
		})
	}
}

func passRoleToLambda(role string) string {
	return `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:PassRole","Resource":"` + role +
		`","Condition":{"StringEquals":{"iam:PassedToService":"lambda.amazonaws.com"}}}]}`
}

func enforcedServer(t *testing.T, users map[string][]string) (*lambdaweb.InMemoryBackend, *httptest.Server) {
	t.Helper()

	backend := lambdaweb.NewInMemoryBackend(testAccountID)
	backend.SetCodeStore(newFakeCodes())
	t.Cleanup(backend.Close)

	h := lambdaweb.NewHandler(backend)
	h.AccountID, h.DefaultRegion = testAccountID, testRegion

	e := echo.New()
	e.Use(func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error {
			req := c.Request()
			c.SetRequest(req.WithContext(awsmeta.Set(req.Context(), awsmeta.FromRequest(req, testRegion))))

			return next(c)
		}
	})
	e.Use(iam.EnforcementMiddleware(&policyBackend{users: users}, iam.EnforcementConfig{
		Global:           config.NewGlobalConfig(testAccountID, testRegion, 0, 0, true, 0),
		ActionExtractors: []iam.ActionExtractor{h},
	}))

	registry := service.NewRegistry()
	require.NoError(t, registry.Register(h))
	e.Use(service.NewServiceRouter(registry).RouteHandler())

	srv := httptest.NewServer(e)
	t.Cleanup(srv.Close)

	return backend, srv
}

func enforcedClient(t *testing.T, url, user string) *lwsdk.Client {
	t.Helper()

	cfg, err := awscfg.LoadDefaultConfig(t.Context(), awscfg.WithRegion(testRegion),
		awscfg.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(user, "s", "")))
	require.NoError(t, err)

	return lwsdk.NewFromConfig(cfg, func(o *lwsdk.Options) { o.BaseEndpoint = aws.String(url) })
}

func TestIAMEnforcement_ResourceScoping(t *testing.T) {
	t.Parallel()

	appARN := "arn:aws:lambda:" + testRegion + ":" + testAccountID + ":web-function/app"
	scoped := allow(`"lambda:GetWebFunction"`, `"`+appARN+`"`)

	tests := []struct {
		name string
		fn   string
		code string
	}{
		{name: "allowed function", fn: "app"},
		{name: "other function", fn: "other", code: "AccessDeniedException"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			backend, srv := enforcedServer(t, map[string][]string{
				"admin": {allow(`"*"`, `"*"`)}, "reader": {scoped},
			})
			_ = backend

			admin := enforcedClient(t, srv.URL, "admin")
			for _, name := range []string{"app", "other"} {
				_, err := admin.CreateWebFunction(t.Context(), &lwsdk.CreateWebFunctionInput{
					FunctionName: aws.String(name), RevisionConfig: revisionConfig(), EndpointConfig: endpointConfig(),
				})
				require.NoError(t, err)
			}

			_, err := enforcedClient(t, srv.URL, "reader").GetWebFunction(t.Context(),
				&lwsdk.GetWebFunctionInput{FunctionName: aws.String(tc.fn)})

			if tc.code == "" {
				require.NoError(t, err)

				return
			}

			assertAPIErrorCode(t, err, tc.code)
		})
	}
}

func TestIAMEnforcement_RevisionEnvironmentNeedsKeyAccess(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		user  string
		code  string
		byARN bool
	}{
		{name: "without decrypt", user: "reader", code: "AccessDeniedException"},
		{name: "with decrypt", user: "decrypter"},
		{name: "function arn without decrypt", user: "reader", byARN: true, code: "AccessDeniedException"},
		{name: "function arn with decrypt", user: "decrypter", byARN: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			backend, srv := enforcedServer(t, map[string][]string{
				"admin":     {allow(`"*"`, `"*"`)},
				"reader":    {allow(`"lambda:GetWebFunctionRevision"`, `"*"`)},
				"decrypter": {allow(`"lambda:GetWebFunctionRevision"`, `"*"`), allow(`"kms:Decrypt"`, `"`+keyARN+`"`)},
			})
			backend.SetKeyCrypter(&fakeCrypter{})

			rc := revisionConfig()
			rc.KmsKeyArn = aws.String(keyARN)
			rc.ServiceConfig.EnvironmentVariables = map[string]string{"A": "b"}

			created, err := enforcedClient(t, srv.URL, "admin").CreateWebFunction(t.Context(),
				&lwsdk.CreateWebFunctionInput{
					FunctionName: aws.String("app"), RevisionConfig: rc, EndpointConfig: endpointConfig(),
				})
			require.NoError(t, err)

			fn := "app"
			if tc.byARN {
				fn = appARN
			}

			_, err = enforcedClient(t, srv.URL, tc.user).GetWebFunctionRevision(t.Context(),
				&lwsdk.GetWebFunctionRevisionInput{
					FunctionName: aws.String(fn),
					RevisionId:   created.Revision.RevisionId,
				})

			if tc.code == "" {
				require.NoError(t, err)

				return
			}

			assertAPIErrorCode(t, err, tc.code)
		})
	}
}
