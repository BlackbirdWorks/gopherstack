package app

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	lambdasdk "github.com/aws/aws-sdk-go-v2/service/lambda"
	lambdatypes "github.com/aws/aws-sdk-go-v2/service/lambda/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLambdaFunctionURLResolvesInFunctionRegion(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		region string
	}{
		{name: "default region", region: "us-east-1"},
		{name: "other region", region: "us-east-2"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fx := newSFNFixture(t)
			client := lambdasdk.NewFromConfig(fx.cfg, func(o *lambdasdk.Options) { o.Region = tt.region })

			_, err := client.CreateFunction(t.Context(), &lambdasdk.CreateFunctionInput{
				FunctionName: aws.String("regional"),
				PackageType:  lambdatypes.PackageTypeImage,
				Code:         &lambdatypes.FunctionCode{ImageUri: aws.String("test:latest")},
				Role:         aws.String("arn:aws:iam::000000000000:role/r"),
			})
			require.NoError(t, err)

			created, err := client.CreateFunctionUrlConfig(t.Context(), &lambdasdk.CreateFunctionUrlConfigInput{
				FunctionName: aws.String("regional"), AuthType: lambdatypes.FunctionUrlAuthTypeNone,
			})
			require.NoError(t, err)

			host := strings.TrimSuffix(strings.TrimPrefix(aws.ToString(created.FunctionUrl), "https://"), "/")
			assert.Contains(t, host, ".lambda-url."+tt.region+".")

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+host+"/", nil)
			req.Host = host

			rec := httptest.NewRecorder()
			fx.handler.ServeHTTP(rec, req)

			assert.NotEqual(t, http.StatusNotFound, rec.Code, rec.Body.String())
		})
	}
}
