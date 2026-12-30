package app

import (
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscfg "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/budgets"
	"github.com/aws/aws-sdk-go-v2/service/codepipeline"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	iambackend "github.com/blackbirdworks/gopherstack/services/iam"
)

const (
	authzAllowBudgets = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"budgets:*","Resource":"*"}]}`
	authzAllowPipes   = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow",` +
		`"Action":"codepipeline:*","Resource":"*"}]}`
	authzDenyDescribe = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"budgets:*","Resource":"*"},` +
		`{"Effect":"Deny","Action":"budgets:DescribeBudgets","Resource":"*"}]}`
)

func TestIdentityPoliciesGateBudgetsAndCodePipeline(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		policy     string
		wantBudget bool
		wantPipe   bool
	}{
		{name: "no policy"},
		{name: "budgets allowed", policy: authzAllowBudgets, wantBudget: true},
		{name: "pipelines allowed", policy: authzAllowPipes, wantPipe: true},
		{name: "explicit deny", policy: authzDenyDescribe},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			e, services := newWiredEcho(t, CLI{EnforceIAM: true})
			srv := httptest.NewServer(e)
			t.Cleanup(srv.Close)

			iamBk, _ := findIAMBackend(services).(*iambackend.InMemoryBackend)
			require.NotNil(t, iamBk)

			key := daxUserKey(t, iamBk, "caller", tt.policy)
			cfg := loadWiredSDKConfig(t,
				awscfg.WithBaseEndpoint(srv.URL),
				awscfg.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(key, "secret", "")),
			)

			_, budgetErr := budgets.NewFromConfig(cfg).DescribeBudgets(t.Context(),
				&budgets.DescribeBudgetsInput{AccountId: aws.String("000000000000")})
			_, pipeErr := codepipeline.NewFromConfig(cfg).ListPipelines(t.Context(), &codepipeline.ListPipelinesInput{})

			assertAuthzOutcome(t, budgetErr, tt.wantBudget, "budgets")
			assertAuthzOutcome(t, pipeErr, tt.wantPipe, "codepipeline")
		})
	}
}

func assertAuthzOutcome(t *testing.T, err error, allowed bool, svc string) {
	t.Helper()

	if allowed {
		require.NoError(t, err, svc)

		return
	}

	var ae smithy.APIError

	require.ErrorAs(t, err, &ae, svc)
	assert.Equal(t, "AccessDeniedException", ae.ErrorCode(), svc)
}
