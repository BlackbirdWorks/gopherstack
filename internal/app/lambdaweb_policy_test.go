package app

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	lambdawebbackend "github.com/blackbirdworks/gopherstack/services/lambdaweb"
)

type fakeWebPolicies map[string]string

func (f fakeWebPolicies) GetResourcePolicy(arn string) (*lambdawebbackend.ResourcePolicy, error) {
	if p, ok := f[arn]; ok {
		return &lambdawebbackend.ResourcePolicy{Policy: p}, nil
	}

	return nil, lambdawebbackend.ErrObjectNotFound
}

func TestLambdaWebPolicyAdapter(t *testing.T) {
	t.Parallel()

	const webARN = "arn:aws:lambda:us-east-1:123456789012:web-function/app"

	tests := []struct {
		name string
		arn  string
		want string
	}{
		{name: "web function", arn: webARN, want: "doc"},
		{name: "revision", arn: webARN + "/revision/r1", want: "doc"},
		{name: "endpoint", arn: webARN + "/endpoint/prod", want: "doc"},
		{name: "no policy", arn: webARN + "x", want: ""},
		{name: "classic function", arn: "arn:aws:lambda:us-east-1:123456789012:function:app", want: ""},
		{name: "s3 object", arn: "arn:aws:s3:::b/k", want: ""},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got, err := lambdaWebPolicyAdapter{backend: fakeWebPolicies{webARN: "doc"}}.
				GetResourcePolicy(t.Context(), tc.arn)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}
