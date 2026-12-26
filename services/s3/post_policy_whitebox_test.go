package s3

import (
	"encoding/base64"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEvalPostPolicy(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	future := `"expiration":"2026-01-01T13:00:00Z"`

	tests := []struct {
		fields   map[string]string
		name     string
		policy   string
		wantCode string
		wantMsg  string
		size     int64
	}{
		{name: "ok", policy: `{` + future + `,"conditions":[{"bucket":"b"},["eq","$key","k"]]}`,
			fields: map[string]string{"key": "k"}},
		{name: "expired", policy: `{"expiration":"2026-01-01T11:00:00Z","conditions":[]}`,
			wantCode: "AccessDenied", wantMsg: "Invalid according to Policy: Policy expired."},
		{name: "no expiration", policy: `{"conditions":[]}`, wantCode: "InvalidPolicyDocument"},
		{name: "bad json", policy: `nope`, wantCode: "InvalidPolicyDocument"},
		{name: "bad condition", policy: `{` + future + `,"conditions":[["gt","$a","1"]]}`,
			wantCode: "InvalidPolicyDocument"},
		{name: "bucket mismatch", policy: `{` + future + `,"conditions":[{"bucket":"other"}]}`,
			wantCode: "AccessDenied", wantMsg: `Policy Condition failed: ["eq", "$bucket", "other"]`},
		{name: "starts with ok", policy: `{` + future + `,"conditions":[["starts-with","$key","up/"]]}`,
			fields: map[string]string{"key": "up/x"}},
		{name: "starts with fail", policy: `{` + future + `,"conditions":[["starts-with","$key","up/"]]}`,
			fields: map[string]string{"key": "x"}, wantCode: "AccessDenied", wantMsg: "Policy Condition failed"},
		{name: "starts with empty covers", policy: `{` + future + `,"conditions":[["starts-with","$Content-Type",""]]}`,
			fields: map[string]string{"content-type": "a/b"}},
		{name: "case insensitive field", policy: `{` + future + `,"conditions":[{"X-Amz-Date":"d"}]}`,
			fields: map[string]string{"x-amz-date": "d"}},
		{name: "extra field", policy: `{` + future + `,"conditions":[]}`,
			fields: map[string]string{"foo": "1", "x-ignore-a": "2"}, wantCode: "AccessDenied",
			wantMsg: "Invalid according to Policy: Extra input fields: foo"},
		{name: "length too big", policy: `{` + future + `,"conditions":[["content-length-range",1,3]]}`,
			size: 4, wantCode: "EntityTooLarge"},
		{name: "length too small", policy: `{` + future + `,"conditions":[["content-length-range","5","9"]]}`,
			size: 4, wantCode: "EntityTooSmall"},
		{name: "length ok", policy: `{` + future + `,"conditions":[["content-length-range",1,4]]}`, size: 4},
		{name: "filename key", policy: `{` + future + `,"conditions":[["starts-with","$key","u/"]]}`,
			fields: map[string]string{"key": "u/${filename}"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := evalPostPolicy(base64.StdEncoding.EncodeToString([]byte(tt.policy)), postPolicyInput{
				fields: tt.fields, bucket: "b", key: "k", size: tt.size, now: now,
			})

			if tt.wantCode == "" {
				assert.Nil(t, got)

				return
			}

			require.NotNil(t, got)
			assert.Equal(t, tt.wantCode, got.code)
			assert.Contains(t, got.message, tt.wantMsg)

			if tt.wantCode == "EntityTooLarge" || tt.wantCode == "EntityTooSmall" {
				assert.Equal(t, http.StatusBadRequest, got.status)
				assert.True(t, got.hasSize)
			}
		})
	}
}

func TestPolicyIsPublic(t *testing.T) {
	t.Parallel()

	doc := func(effect, principal, cond string) string {
		if cond != "" {
			cond = `,"Condition":` + cond
		}

		return `{"Statement":[{"Effect":"` + effect + `","Principal":` + principal +
			`,"Action":"s3:GetObject","Resource":"*"` + cond + `}]}`
	}

	tests := []struct {
		name   string
		policy string
		want   bool
	}{
		{"deny only", doc("Deny", `"*"`, ""), false},
		{"allow wildcard", doc("Allow", `"*"`, ""), true},
		{"allow aws list", doc("Allow", `{"AWS":["*"]}`, ""), true},
		{"allow fixed principal", doc("Allow", `{"AWS":"arn:aws:iam::123456789012:root"}`, ""), false},
		{"fixed arn", doc("Allow", `"*"`, `{"ArnLike":{"aws:SourceArn":"arn:aws:sns:us-east-1:1:t"}}`), false},
		{"wildcard arn", doc("Allow", `"*"`, `{"ArnLike":{"aws:SourceArn":"*"}}`), true},
		{"list with wildcard", doc("Allow", `"*"`, `{"StringEquals":{"aws:SourceVpc":["vpc-1","vpc-*"]}}`), true},
		{"private cidr", doc("Allow", `"*"`, `{"IpAddress":{"aws:SourceIp":"10.0.0.0/8"}}`), false},
		{"slash 7", doc("Allow", `"*"`, `{"IpAddress":{"aws:SourceIp":"8.0.0.0/7"}}`), true},
		{"slash 8", doc("Allow", `"*"`, `{"IpAddress":{"aws:SourceIp":"8.0.0.0/8"}}`), false},
		{"ipv6 slash 16", doc("Allow", `"*"`, `{"IpAddress":{"aws:SourceIp":"2001::/16"}}`), true},
		{"ipv6 slash 48", doc("Allow", `"*"`, `{"IpAddress":{"aws:SourceIp":"2001:db8::/48"}}`), false},
		{"bare ip", doc("Allow", `"*"`, `{"IpAddress":{"aws:SourceIp":"203.0.113.9"}}`), false},
		{"not ip", doc("Allow", `"*"`, `{"NotIpAddress":{"aws:SourceIp":"203.0.113.9"}}`), true},
		{"access point wildcard name", doc("Allow", `"*"`,
			`{"StringLike":{"s3:DataAccessPointArn":"arn:aws:s3:us-west-2:123456789012:accesspoint/*"}}`), false},
		{"access point wildcard account", doc("Allow", `"*"`,
			`{"StringLike":{"s3:DataAccessPointArn":"arn:aws:s3:us-west-2:*:accesspoint/x"}}`), true},
		{"org id", doc("Allow", `"*"`, `{"StringEquals":{"aws:PrincipalOrgID":"o-abc"}}`), false},
		{"for any value", doc("Allow", `"*"`, `{"ForAnyValue:StringEquals":{"aws:SourceVpce":"vpce-1"}}`), false},
		{"malformed", `{`, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, policyIsPublic(tt.policy))
		})
	}
}
