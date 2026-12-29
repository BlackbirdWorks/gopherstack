package iam

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
)

func TestSessionPolicyLimits(t *testing.T) {
	t.Parallel()

	const (
		session = "arn:aws:sts::000000000000:assumed-role/R/s"
		other   = "arn:aws:iam::000000000000:user/other"
		bucket  = "arn:aws:s3:::b/*"
	)

	allow := func(action string) string {
		return `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"` + action + `","Resource":"*"}]}`
	}
	resource := func(principal string) string {
		return `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"` + principal +
			`"},"Action":"s3:GetObject","Resource":"` + bucket + `"}]}`
	}

	deny := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"*","Resource":"*"},` +
		`{"Effect":"Deny","Action":"s3:GetObject","Resource":"*"}]}`

	tests := []struct {
		name     string
		inline   []string
		resource []string
		want     bool
	}{
		{name: "no session policy", want: true},
		{name: "session policy allows", inline: []string{allow("s3:*")}, want: true},
		{name: "session policy omits action", inline: []string{allow("sqs:*")}, want: false},
		{name: "resource policy names session", inline: []string{allow("sqs:*")},
			resource: []string{resource(session)}, want: true},
		{name: "resource policy names session but session denies", inline: []string{deny},
			resource: []string{resource(session)}, want: false},
		{name: "resource policy names other", inline: []string{allow("sqs:*")},
			resource: []string{resource(other)}, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := awsmeta.Set(context.Background(), &awsmeta.Metadata{
				Principal: &awsmeta.Principal{SessionPolicies: tt.inline},
			})
			cc := ConditionContext{PrincipalARN: session}
			dec := requestDecision{allow: true}

			got := applyCallerSessionPolicies(ctx, nil, dec, tt.resource, "s3:GetObject", bucket, cc)

			assert.Equal(t, tt.want, got.allow)
		})
	}
}
