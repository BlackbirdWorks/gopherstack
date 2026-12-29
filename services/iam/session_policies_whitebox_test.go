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

type lookupBackend struct {
	EnforcementBackend
	docs map[string]string
}

func (l lookupBackend) ManagedPolicyDocument(arn string) (string, bool) {
	d, ok := l.docs[arn]

	return d, ok
}

func TestSessionManagedPolicyResolution(t *testing.T) {
	t.Parallel()

	const (
		session = "arn:aws:sts::000000000000:assumed-role/R/s"
		bucket  = "arn:aws:s3:::b/*"
		known   = "arn:aws:iam::000000000000:policy/known"
		unknown = "arn:aws:iam::000000000000:policy/unknown"
	)

	allowAll := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"*","Resource":"*"}]}`
	resource := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"` + session +
		`"},"Action":"s3:GetObject","Resource":"` + bucket + `"}]}`

	tests := []struct {
		name     string
		arn      string
		resource []string
		want     bool
	}{
		{name: "resolved allow", arn: known, want: true},
		{name: "unresolved denies", arn: unknown},
		{name: "unresolved denies despite direct session grant", arn: unknown, resource: []string{resource}},
		{name: "resolved keeps direct session grant", arn: known, resource: []string{resource}, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := awsmeta.Set(context.Background(), &awsmeta.Metadata{
				Principal: &awsmeta.Principal{SessionPolicyArns: []string{tt.arn}},
			})
			b := lookupBackend{docs: map[string]string{known: allowAll}}

			got := applyCallerSessionPolicies(ctx, b, requestDecision{allow: true}, tt.resource,
				"s3:GetObject", bucket, ConditionContext{PrincipalARN: session})

			assert.Equal(t, tt.want, got.allow)
		})
	}
}

func TestSessionPoliciesReportExplicitDenyFromAnyDocument(t *testing.T) {
	t.Parallel()

	omit := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sqs:*","Resource":"*"}]}`
	deny := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"*","Resource":"*"},` +
		`{"Effect":"Deny","Action":"s3:GetObject","Resource":"*"}]}`

	tests := []struct {
		name         string
		docs         []string
		wantExplicit bool
	}{
		{name: "implicit only", docs: []string{omit}},
		{name: "deny after omission", docs: []string{omit, deny}, wantExplicit: true},
		{name: "deny before omission", docs: []string{deny, omit}, wantExplicit: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := applySessionPolicies(tt.docs, requestDecision{allow: true}, "s3:GetObject", "arn:aws:s3:::b/k",
				ConditionContext{})

			assert.False(t, got.allow)
			assert.Equal(t, tt.wantExplicit, got.explicit)
		})
	}
}

func TestUnresolvedManagedSessionPolicyKeepsInlineExplicitDeny(t *testing.T) {
	t.Parallel()

	const (
		session = "arn:aws:sts::000000000000:assumed-role/R/s"
		bucket  = "arn:aws:s3:::b/*"
	)

	inlineDeny := `{"Version":"2012-10-17","Statement":[{"Sid":"DenyRead","Effect":"Deny","Action":"s3:GetObject",` +
		`"Resource":"*"}]}`
	inlineAllow := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"*","Resource":"*"}]}`
	resource := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"` + session +
		`"},"Action":"s3:GetObject","Resource":"` + bucket + `"}]}`

	tests := []struct {
		name         string
		inline       string
		wantSid      string
		resource     []string
		wantExplicit bool
	}{
		{name: "inline deny wins over unresolved arn", inline: inlineDeny, wantExplicit: true, wantSid: "DenyRead"},
		{name: "inline deny wins with direct session grant", inline: inlineDeny, resource: []string{resource},
			wantExplicit: true, wantSid: "DenyRead"},
		{name: "unresolved arn alone is implicit", inline: inlineAllow},
		{name: "unresolved arn with direct session grant is implicit", inline: inlineAllow,
			resource: []string{resource}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := awsmeta.Set(context.Background(), &awsmeta.Metadata{
				Principal: &awsmeta.Principal{
					SessionPolicies:   []string{tt.inline},
					SessionPolicyArns: []string{"arn:aws:iam::000000000000:policy/gone"},
				},
			})

			got := applyCallerSessionPolicies(ctx, lookupBackend{}, requestDecision{allow: true}, tt.resource,
				"s3:GetObject", bucket, ConditionContext{PrincipalARN: session})

			assert.False(t, got.allow)
			assert.Equal(t, tt.wantExplicit, got.explicit)
			assert.Equal(t, tt.wantSid, got.match.Sid)
		})
	}
}
