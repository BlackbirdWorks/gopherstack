package dsql

import (
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/credentials"
	dsqlauth "github.com/aws/aws-sdk-go-v2/feature/dsql/auth"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEnforcedResourcePolicy(t *testing.T) {
	t.Parallel()

	const (
		endpoint   = "abcdefghijklmnopqrstuvwxyz.dsql.us-east-1.on.aws"
		region     = "us-east-1"
		otherAlice = "arn:aws:iam::210987654321:user/alice"
	)

	doc := func(effect, principal string) string {
		return `{"Version":"2012-10-17","Statement":[{"Effect":"` + effect + `","Principal":` + principal +
			`,"Action":"dsql:DbConnectAdmin","Resource":"*"}]}`
	}
	identityAllow := doc("Allow", `"*"`)
	named := `{"AWS":"` + fakeUserARN + `"}`
	crossNamed := `{"AWS":"` + otherAlice + `"}`

	tests := []struct {
		name     string
		resource string
		userARN  string
		identity []string
		wantDeny bool
	}{
		{name: "resource allows named user", resource: doc("Allow", named)},
		{name: "resource allows everyone", resource: doc("Allow", `"*"`)},
		{name: "resource names someone else", resource: doc("Allow", crossNamed), wantDeny: true},
		{name: "no policy anywhere", wantDeny: true},
		{name: "resource deny beats identity allow", resource: doc("Deny", named), identity: []string{identityAllow},
			wantDeny: true},
		{name: "identity allow without resource policy", identity: []string{identityAllow}},
		{name: "cross account resource only", resource: doc("Allow", crossNamed), userARN: otherAlice, wantDeny: true},
		{name: "cross account identity only", identity: []string{identityAllow}, userARN: otherAlice, wantDeny: true},
		{name: "cross account both", resource: doc("Allow", crossNamed), identity: []string{identityAllow},
			userARN: otherAlice},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			target := authTarget{
				endpoint: endpoint, region: region, port: 49152, policy: tt.resource,
				arn: "arn:aws:dsql:us-east-1:123456789012:cluster/abcdefghijklmnopqrstuvwxyz",
			}
			cfg := IAMAuthConfig{
				Identities: fakeIdentities{policies: tt.identity, userARN: tt.userARN}, Enforce: true,
			}
			creds := credentials.NewStaticCredentialsProvider(fakeAccessKey, fakeSecretKey, "")

			tok, err := dsqlauth.GenerateDBConnectAdminAuthToken(t.Context(), endpoint, region, creds)
			require.NoError(t, err)

			sess, err := authenticateToken(cfg, target, "admin", tok, "127.0.0.1", time.Now(), nil)
			if tt.wantDeny {
				require.ErrorIs(t, err, errTokenDenied)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, "admin", sess.role)
		})
	}
}

func TestClusterPolicyDocument(t *testing.T) {
	t.Parallel()

	const policy = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*",` +
		`"Action":"dsql:DbConnectAdmin","Resource":"*"}]}`

	b := NewInMemoryBackend()
	c, err := b.CreateCluster("123456789012", "us-east-1", CreateClusterInput{})
	require.NoError(t, err)

	assert.Empty(t, b.clusterPolicyDocument(c.Identifier))

	_, err = b.PutClusterPolicy(c.Identifier, policy, "")
	require.NoError(t, err)
	assert.JSONEq(t, policy, b.clusterPolicyDocument(c.Identifier))

	_, err = b.DeleteClusterPolicy(c.Identifier, "")
	require.NoError(t, err)
	assert.Empty(t, b.clusterPolicyDocument(c.Identifier))
	assert.Empty(t, b.clusterPolicyDocument("missing"))
}
