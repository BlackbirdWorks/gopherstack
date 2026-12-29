package iam_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	"github.com/blackbirdworks/gopherstack/services/iam"
	"github.com/blackbirdworks/gopherstack/services/sts"
)

type keyAuthzEnv struct {
	iam *iam.InMemoryBackend
	sts *sts.InMemoryBackend
	cfg iam.EnforcementConfig
}

type scpOnly map[string][]iam.SCPLevel

func (s scpOnly) SCPsForAccount(a string) ([]iam.SCPLevel, bool) {
	l, ok := s[a]

	return l, ok
}

const (
	keyAuthzAccount = "000000000000"
	allowDAXDoc     = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"dax:*","Resource":"*"}]}`
	allowDenyPut    = `{"Version":"2012-10-17","Statement":[` +
		`{"Effect":"Allow","Action":"dax:*","Resource":"*"},` +
		`{"Effect":"Deny","Action":"dax:PutItem","Resource":"*"}]}`
	allowS3Doc      = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}`
	allowGetOnlyDoc = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"dax:GetItem","Resource":"*"}]}`
	allowLoopback   = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"dax:*","Resource":"*",` +
		`"Condition":{"IpAddress":{"aws:SourceIp":"127.0.0.0/8"}}}]}`
	scpDenyPut = `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"dax:PutItem","Resource":"*"}]}`
	trustAny   = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"*"},` +
		`"Action":"sts:AssumeRole"}]}`
	clusterARN = "arn:aws:dax:us-east-1:000000000000:cache/c"
)

func userKey(t *testing.T, env *keyAuthzEnv, policy, boundaryDoc string) iam.KeyCaller {
	t.Helper()

	const name = "u"

	_, err := env.iam.CreateUser(name, "/", "")
	require.NoError(t, err)

	if policy != "" {
		require.NoError(t, env.iam.PutUserPolicy(name, "p", policy))
	}

	if boundaryDoc != "" {
		pol, perr := env.iam.CreatePolicy(name+"-boundary", "/", boundaryDoc)
		require.NoError(t, perr)
		require.NoError(t, env.iam.PutUserPermissionsBoundary(name, pol.Arn))
	}

	k, err := env.iam.CreateAccessKey(name)
	require.NoError(t, err)

	return iam.KeyCaller{AccessKeyID: k.AccessKeyID, SourceIP: "127.0.0.1"}
}

func TestKeyAuthorizerAllows(t *testing.T) {
	t.Parallel()

	tests := []struct {
		setup  func(t *testing.T, env *keyAuthzEnv) iam.KeyCaller
		name   string
		action string
		want   bool
	}{
		{
			name: "root session", action: "dax:PutItem", want: true,
			setup: func(t *testing.T, env *keyAuthzEnv) iam.KeyCaller {
				t.Helper()

				resp, err := env.sts.GetSessionToken(&sts.GetSessionTokenInput{})
				require.NoError(t, err)
				c := resp.GetSessionTokenResult.Credentials

				return iam.KeyCaller{AccessKeyID: c.AccessKeyID, SessionToken: c.SessionToken}
			},
		},
		{
			name: "user allow", action: "dax:GetItem", want: true,
			setup: func(t *testing.T, env *keyAuthzEnv) iam.KeyCaller {
				t.Helper()

				return userKey(t, env, allowDAXDoc, "")
			},
		},
		{
			name: "user without policy", action: "dax:GetItem",
			setup: func(t *testing.T, env *keyAuthzEnv) iam.KeyCaller {
				t.Helper()

				return userKey(t, env, "", "")
			},
		},
		{
			name: "explicit deny wins", action: "dax:PutItem",
			setup: func(t *testing.T, env *keyAuthzEnv) iam.KeyCaller {
				t.Helper()

				return userKey(t, env, allowDenyPut, "")
			},
		},
		{
			name: "boundary allows its action", action: "dax:GetItem", want: true,
			setup: func(t *testing.T, env *keyAuthzEnv) iam.KeyCaller {
				t.Helper()

				return userKey(t, env, allowDAXDoc, allowGetOnlyDoc)
			},
		},
		{
			name: "boundary limits other actions", action: "dax:PutItem",
			setup: func(t *testing.T, env *keyAuthzEnv) iam.KeyCaller {
				t.Helper()

				return userKey(t, env, allowDAXDoc, allowGetOnlyDoc)
			},
		},
		{
			name: "scp deny", action: "dax:PutItem",
			setup: func(t *testing.T, env *keyAuthzEnv) iam.KeyCaller {
				t.Helper()

				env.cfg.SCPs = scpOnly{keyAuthzAccount: levels(rcpAllowAll, scpDenyPut)}

				return userKey(t, env, allowDAXDoc, "")
			},
		},
		{
			name: "scp does not touch other actions", action: "dax:GetItem", want: true,
			setup: func(t *testing.T, env *keyAuthzEnv) iam.KeyCaller {
				t.Helper()

				env.cfg.SCPs = scpOnly{keyAuthzAccount: levels(rcpAllowAll, scpDenyPut)}

				return userKey(t, env, allowDAXDoc, "")
			},
		},
		{
			name: "source ip inside range", action: "dax:GetItem", want: true,
			setup: func(t *testing.T, env *keyAuthzEnv) iam.KeyCaller {
				t.Helper()

				return userKey(t, env, allowLoopback, "")
			},
		},
		{
			name: "source ip outside range", action: "dax:GetItem",
			setup: func(t *testing.T, env *keyAuthzEnv) iam.KeyCaller {
				t.Helper()

				c := userKey(t, env, allowLoopback, "")
				c.SourceIP = "10.1.2.3"

				return c
			},
		},
		{
			name: "audit mode never denies", action: "dax:PutItem", want: true,
			setup: func(t *testing.T, env *keyAuthzEnv) iam.KeyCaller {
				t.Helper()

				env.cfg.Audit = true

				return userKey(t, env, allowDenyPut, "")
			},
		},
		{
			name: "unresolved key passes like http", action: "dax:GetItem", want: true,
			setup: func(*testing.T, *keyAuthzEnv) iam.KeyCaller {
				return iam.KeyCaller{AccessKeyID: "test"}
			},
		},
		{
			name: "no credentials pass like http", action: "dax:GetItem", want: true,
			setup: func(*testing.T, *keyAuthzEnv) iam.KeyCaller { return iam.KeyCaller{} },
		},
		{
			name: "unresolved key of another account fails closed", action: "dax:GetItem",
			setup: func(*testing.T, *keyAuthzEnv) iam.KeyCaller {
				return iam.KeyCaller{AccessKeyID: "123456789012"}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := &keyAuthzEnv{iam: iam.NewInMemoryBackend(), sts: sts.NewInMemoryBackend()}
			caller := tt.setup(t, env)

			authz := &iam.KeyAuthorizer{
				Backend: env.iam, Resolvers: awsmeta.PrincipalResolverChain{env.sts}, Config: env.cfg,
			}

			assert.Equal(t, tt.want, authz.Allows(context.Background(), caller, tt.action, clusterARN))
		})
	}
}

func TestKeyAuthorizerAssumedRoleSession(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		policy  string
		session string
		action  string
		want    bool
	}{
		{name: "role allows", policy: allowDAXDoc, action: "dax:GetItem", want: true},
		{name: "session policy allows", policy: allowDAXDoc, session: allowDAXDoc, action: "dax:GetItem", want: true},
		{name: "session policy omits action", policy: allowDAXDoc, session: allowS3Doc, action: "dax:GetItem"},
		{name: "session policy denies action", policy: allowDAXDoc, session: allowDenyPut, action: "dax:PutItem"},
		{name: "role explicit deny", policy: allowDenyPut, action: "dax:PutItem"},
		{name: "role without policy", action: "dax:GetItem"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ib, sb := iam.NewInMemoryBackend(), sts.NewInMemoryBackend()

			role, err := ib.CreateRole("r", "/", trustAny, "")
			require.NoError(t, err)

			if tt.policy != "" {
				require.NoError(t, ib.PutRolePolicy("r", "p", tt.policy))
			}

			resp, err := sb.AssumeRole(&sts.AssumeRoleInput{
				RoleArn: role.Arn, RoleSessionName: "sess", Policy: tt.session,
			})
			require.NoError(t, err)
			c := resp.AssumeRoleResult.Credentials

			authz := &iam.KeyAuthorizer{Backend: ib, Resolvers: awsmeta.PrincipalResolverChain{sb}}
			caller := iam.KeyCaller{AccessKeyID: c.AccessKeyID, SessionToken: c.SessionToken}

			assert.Equal(t, tt.want, authz.Allows(context.Background(), caller, tt.action, clusterARN))
		})
	}
}
