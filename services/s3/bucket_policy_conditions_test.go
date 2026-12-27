package s3_test

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk_s3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/httpclient"
)

func policyDoc(effect, principal, cond string) string {
	c := ""
	if cond != "" {
		c = `,"Condition":` + cond
	}

	return `{"Version":"2012-10-17","Statement":[{"Effect":"` + effect + `","Principal":` + principal +
		`,"Action":"s3:GetObject","Resource":"arn:aws:s3:::` + postBucket + `/*"` + c + `}]}`
}

func singleStatementPolicy(effect, cond string) string {
	c := ""
	if cond != "" {
		c = `,"Condition":` + cond
	}

	return `{"Version":"2012-10-17","Statement":{"Effect":"` + effect + `","Principal":"*",` +
		`"Action":"s3:GetObject","Resource":"arn:aws:s3:::` + postBucket + `/*"` + c + `}}`
}

func TestBucketPolicy_ConditionsEvaluated(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		effect     string
		cond       string
		mode       postMode
		wantDenied bool
	}{
		{"deny ip other", "Deny", `{"IpAddress":{"aws:SourceIp":"203.0.113.0/24"}}`, modeDefault, false},
		{"deny ip own", "Deny", `{"IpAddress":{"aws:SourceIp":"127.0.0.0/8"}}`, modeDefault, true},
		{"deny not ip", "Deny", `{"NotIpAddress":{"aws:SourceIp":"127.0.0.0/8"}}`, modeDefault, false},
		{"deny tls only", "Deny", `{"Bool":{"aws:SecureTransport":"false"}}`, modeDefault, true},
		{"deny tls true", "Deny", `{"Bool":{"aws:SecureTransport":"true"}}`, modeDefault, false},
		{"deny bool literal", "Deny", `{"Bool":{"aws:SecureTransport":false}}`, modeDefault, true},
		{"deny absent key", "Deny", `{"StringEquals":{"aws:SourceVpce":"vpce-1"}}`, modeDefault, false},
		{"deny absent key negated", "Deny", `{"StringNotEquals":{"aws:SourceVpce":"vpce-1"}}`, modeDefault, true},
		{"deny absent key not like", "Deny", `{"StringNotLike":{"aws:SourceVpce":"*"}}`, modeDefault, true},
		{"deny absent key arn not like", "Deny", `{"ArnNotLike":{"aws:SourceArn":"*"}}`, modeDefault, true},
		{"deny absent key like", "Deny", `{"StringLike":{"aws:SourceVpce":"*"}}`, modeDefault, false},
		{"deny null", "Deny", `{"Null":{"aws:SourceVpce":"true"}}`, modeDefault, true},
		{"deny unknown key", "Deny", `{"StringEquals":{"s3:nonsense":"x"}}`, modeDefault, false},
		{"allow ip other", "Allow", `{"IpAddress":{"aws:SourceIp":"203.0.113.0/24"}}`, modeValidate, true},
		{"allow ip own", "Allow", `{"IpAddress":{"aws:SourceIp":"127.0.0.0/8"}}`, modeValidate, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newPostEnv(t, tt.mode)
			_, err := env.client.PutObject(t.Context(), &sdk_s3.PutObjectInput{
				Bucket: aws.String(postBucket), Key: aws.String("k"), Body: strings.NewReader("hi"),
			})
			require.NoError(t, err)

			_, err = env.client.PutBucketPolicy(t.Context(), &sdk_s3.PutBucketPolicyInput{
				Bucket: aws.String(postBucket), Policy: aws.String(policyDoc(tt.effect, `"*"`, tt.cond)),
			})
			require.NoError(t, err)

			var denied bool

			if tt.effect == "Deny" {
				_, err = env.client.GetObject(t.Context(), &sdk_s3.GetObjectInput{
					Bucket: aws.String(postBucket), Key: aws.String("k"),
				})
				denied = err != nil
			} else {
				url := env.srv.URL + "/" + postBucket + "/k"
				req, rerr := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
				require.NoError(t, rerr)

				resp, gerr := httpclient.New(10 * time.Second).Do(req)
				require.NoError(t, gerr)
				_ = resp.Body.Close()
				denied = resp.StatusCode == http.StatusForbidden
			}

			assert.Equal(t, tt.wantDenied, denied)
		})
	}
}

func TestBucketPolicy_BlockPublicPolicy(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		policy  string
		wantErr bool
	}{
		{"tls only deny", policyDoc("Deny", `"*"`, `{"Bool":{"aws:SecureTransport":"false"}}`), false},
		{"unconditioned deny", policyDoc("Deny", `"*"`, ""), false},
		{"public allow", policyDoc("Allow", `"*"`, ""), true},
		{"public aws allow", policyDoc("Allow", `{"AWS":"*"}`, ""), true},
		{"allow fixed vpc", policyDoc("Allow", `"*"`, `{"StringEquals":{"aws:SourceVpc":"vpc-1234"}}`), false},
		{"allow wildcard vpc", policyDoc("Allow", `"*"`, `{"StringLike":{"aws:SourceVpc":"vpc-*"}}`), true},
		{"allow narrow ip", policyDoc("Allow", `"*"`, `{"IpAddress":{"aws:SourceIp":"203.0.113.0/24"}}`), false},
		{"allow broad ip", policyDoc("Allow", `"*"`, `{"IpAddress":{"aws:SourceIp":"0.0.0.0/1"}}`), true},
		{"allow secure transport only", policyDoc("Allow", `"*"`, `{"Bool":{"aws:SecureTransport":"true"}}`), true},
		{"allow ifexists vpc", policyDoc("Allow", `"*"`, `{"StringEqualsIfExists":{"aws:SourceVpc":"vpc-1"}}`), true},
		{"allow negated vpc", policyDoc("Allow", `"*"`, `{"StringNotEquals":{"aws:SourceVpc":"vpc-1"}}`), true},
		{"allow account", policyDoc("Allow", `"*"`, `{"StringEquals":{"aws:SourceAccount":"123456789012"}}`), false},
		{"allow single statement object", singleStatementPolicy("Allow", ""), true},
		{"allow for all values vpce", policyDoc("Allow", `"*"`,
			`{"ForAllValues:StringEquals":{"aws:SourceVpce":"vpce-1"}}`), true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newPostEnv(t, modeDefault)
			_, err := env.client.PutPublicAccessBlock(t.Context(), &sdk_s3.PutPublicAccessBlockInput{
				Bucket: aws.String(postBucket),
				PublicAccessBlockConfiguration: &types.PublicAccessBlockConfiguration{
					BlockPublicAcls: aws.Bool(true), IgnorePublicAcls: aws.Bool(true),
					BlockPublicPolicy: aws.Bool(true), RestrictPublicBuckets: aws.Bool(true),
				},
			})
			require.NoError(t, err)

			_, err = env.client.PutBucketPolicy(t.Context(), &sdk_s3.PutBucketPolicyInput{
				Bucket: aws.String(postBucket), Policy: aws.String(tt.policy),
			})

			if tt.wantErr {
				require.ErrorContains(t, err, "AccessDenied")

				return
			}

			require.NoError(t, err)

			got, gerr := env.client.GetBucketPolicy(t.Context(), &sdk_s3.GetBucketPolicyInput{
				Bucket: aws.String(postBucket),
			})
			require.NoError(t, gerr)
			assert.Equal(t, tt.policy, aws.ToString(got.Policy))
		})
	}
}

func TestBucketPolicy_PolicyStatusUsesPublicDefinition(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		policy string
		want   bool
	}{
		{"tls only deny", policyDoc("Deny", `"*"`, `{"Bool":{"aws:SecureTransport":"false"}}`), false},
		{"public allow", policyDoc("Allow", `"*"`, ""), true},
		{"restricted allow", policyDoc("Allow", `"*"`, `{"StringEquals":{"aws:SourceVpce":"vpce-1"}}`), false},
		{"single statement object", singleStatementPolicy("Allow", ""), true},
		{"for all values vpce", policyDoc("Allow", `"*"`,
			`{"ForAllValues:StringEquals":{"aws:SourceVpce":"vpce-1"}}`), true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newPostEnv(t, modeDefault)
			_, err := env.client.PutBucketPolicy(t.Context(), &sdk_s3.PutBucketPolicyInput{
				Bucket: aws.String(postBucket), Policy: aws.String(tt.policy),
			})
			require.NoError(t, err)

			out, err := env.client.GetBucketPolicyStatus(t.Context(), &sdk_s3.GetBucketPolicyStatusInput{
				Bucket: aws.String(postBucket),
			})
			require.NoError(t, err)
			assert.Equal(t, tt.want, aws.ToBool(out.PolicyStatus.IsPublic))
		})
	}
}

func TestBucketPolicy_SingleStatementObjectEnforced(t *testing.T) {
	t.Parallel()

	env := newPostEnv(t, modeDefault)
	_, err := env.client.PutObject(t.Context(), &sdk_s3.PutObjectInput{
		Bucket: aws.String(postBucket), Key: aws.String("k"), Body: strings.NewReader("hi"),
	})
	require.NoError(t, err)

	_, err = env.client.PutBucketPolicy(t.Context(), &sdk_s3.PutBucketPolicyInput{
		Bucket: aws.String(postBucket), Policy: aws.String(singleStatementPolicy("Deny", "")),
	})
	require.NoError(t, err)

	_, err = env.client.GetObject(t.Context(), &sdk_s3.GetObjectInput{
		Bucket: aws.String(postBucket), Key: aws.String("k"),
	})
	require.ErrorContains(t, err, "AccessDenied")
}

func anonGet(t *testing.T, env *postEnv, key string) int {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, env.srv.URL+"/"+postBucket+"/"+key, nil)
	require.NoError(t, err)

	resp, err := httpclient.New(10 * time.Second).Do(req)
	require.NoError(t, err)

	_ = resp.Body.Close()

	return resp.StatusCode
}

func TestBucketPolicy_RestrictPublicBucketsAppliesToWholePolicy(t *testing.T) {
	t.Parallel()

	stmt := func(cond string) string {
		c := ""
		if cond != "" {
			c = `,"Condition":` + cond
		}

		return `{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::` +
			postBucket + `/*"` + c + `}`
	}
	loopback := `{"IpAddress":{"aws:SourceIp":"127.0.0.0/8"}}`

	tests := []struct {
		name     string
		policy   string
		restrict bool
		want     int
	}{
		{
			"public plus restricted",
			`{"Statement":[` + stmt("") + `,` + stmt(loopback) + `]}`,
			true,
			http.StatusForbidden,
		},
		{"restricted first", `{"Statement":[` + stmt(loopback) + `,` + stmt("") + `]}`, true, http.StatusForbidden},
		{
			"restricted only",
			`{"Statement":[` + stmt(`{"IpAddress":{"aws:SourceIp":"127.0.0.0/8"}}`) + `]}`,
			true,
			http.StatusOK,
		},
		{"public without restrict", `{"Statement":[` + stmt("") + `]}`, false, http.StatusOK},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newPostEnv(t, modeValidate)
			_, err := env.client.PutObject(t.Context(), &sdk_s3.PutObjectInput{
				Bucket: aws.String(postBucket), Key: aws.String("k"), Body: strings.NewReader("hi"),
			})
			require.NoError(t, err)

			_, err = env.client.PutPublicAccessBlock(t.Context(), &sdk_s3.PutPublicAccessBlockInput{
				Bucket: aws.String(postBucket),
				PublicAccessBlockConfiguration: &types.PublicAccessBlockConfiguration{
					RestrictPublicBuckets: aws.Bool(tt.restrict),
				},
			})
			require.NoError(t, err)

			_, err = env.client.PutBucketPolicy(t.Context(), &sdk_s3.PutBucketPolicyInput{
				Bucket: aws.String(postBucket), Policy: aws.String(tt.policy),
			})
			require.NoError(t, err)

			assert.Equal(t, tt.want, anonGet(t, env, "k"))
		})
	}
}

func TestBucketPolicy_ExistingObjectTagReadsRequestedVersion(t *testing.T) {
	t.Parallel()

	env := newPostEnv(t, modeDefault)
	ctx := t.Context()

	_, err := env.client.PutBucketVersioning(ctx, &sdk_s3.PutBucketVersioningInput{
		Bucket:                  aws.String(postBucket),
		VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled},
	})
	require.NoError(t, err)

	put := func(body string) string {
		out, perr := env.client.PutObject(ctx, &sdk_s3.PutObjectInput{
			Bucket: aws.String(postBucket), Key: aws.String("k"), Body: strings.NewReader(body),
		})
		require.NoError(t, perr)

		return aws.ToString(out.VersionId)
	}

	v1 := put("one")
	_, err = env.client.PutObjectTagging(ctx, &sdk_s3.PutObjectTaggingInput{
		Bucket: aws.String(postBucket), Key: aws.String("k"), VersionId: aws.String(v1),
		Tagging: &types.Tagging{
			TagSet: []types.Tag{{Key: aws.String("classification"), Value: aws.String("confidential")}},
		},
	})
	require.NoError(t, err)

	v2 := put("two")

	_, err = env.client.PutBucketPolicy(ctx, &sdk_s3.PutBucketPolicyInput{
		Bucket: aws.String(postBucket),
		Policy: aws.String(policyDoc("Deny", `"*"`,
			`{"StringEquals":{"s3:ExistingObjectTag/classification":"confidential"}}`)),
	})
	require.NoError(t, err)

	tests := []struct {
		version  *string
		name     string
		wantDeny bool
	}{
		{aws.String(v1), "old version", true},
		{aws.String(v2), "new version", false},
		{nil, "latest", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, gerr := env.client.GetObject(ctx, &sdk_s3.GetObjectInput{
				Bucket: aws.String(postBucket), Key: aws.String("k"), VersionId: tt.version,
			})

			if tt.wantDeny {
				require.ErrorContains(t, gerr, "AccessDenied")

				return
			}

			require.NoError(t, gerr)
		})
	}
}
