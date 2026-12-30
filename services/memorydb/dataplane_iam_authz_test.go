package memorydb_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/iam"
	"github.com/blackbirdworks/gopherstack/services/memorydb"
)

type fakeMemoryDBIdentities struct {
	policies []string
}

func (f fakeMemoryDBIdentities) ListAllAccessKeys() []iam.AccessKey {
	return []iam.AccessKey{{AccessKeyID: "AKIDEXAMPLE", SecretAccessKey: "secret", Status: "Active"}}
}

func (f fakeMemoryDBIdentities) GetUserByAccessKeyID(string) (*iam.User, error) {
	return &iam.User{UserName: "alice", Arn: "arn:aws:iam::123456789012:user/alice"}, nil
}

func (f fakeMemoryDBIdentities) GetPoliciesForUser(string) ([]string, error) { return f.policies, nil }

func TestDataPlane_IAMAuthVerifiesAndAuthorizes(t *testing.T) {
	t.Parallel()

	const (
		connectAll  = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"memorydb:Connect","Resource":"*"}]}`
		clusterOnly = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"memorydb:Connect",` +
			`"Resource":"arn:aws:memorydb:*:*:cluster/*"}]}`
	)

	tests := []struct {
		name     string
		secret   string
		policies []string
		enforce  bool
		wantOK   bool
	}{
		{name: "signature matches without enforcement", secret: "secret", wantOK: true},
		{name: "wrong secret", secret: "other", wantOK: false},
		{name: "enforced and allowed", secret: "secret", policies: []string{connectAll}, enforce: true, wantOK: true},
		{name: "enforced without policy", secret: "secret", enforce: true, wantOK: false},
		{name: "enforced cluster only", secret: "secret", policies: []string{clusterOnly}, enforce: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			h, b := newDataPlaneHandler(t, memorydb.EngineEmbedded)
			b.SetIAMAuth(func() memorydb.IAMAuthConfig {
				return memorydb.IAMAuthConfig{
					Identities: fakeMemoryDBIdentities{policies: tt.policies},
					Enforce:    tt.enforce,
				}
			})

			rec := doRequest(t, h, "CreateUser", map[string]any{
				"UserName": "iamuser", "AccessString": "on ~* +@all",
				"AuthenticationMode": map[string]any{"Type": "iam"},
			})
			require.Equal(t, 200, rec.Code, rec.Body.String())
			rec = doRequest(t, h, "CreateACL", map[string]any{"ACLName": "iamacl", "UserNames": []string{"iamuser"}})
			require.Equal(t, 200, rec.Code, rec.Body.String())

			cl := createClusterObj(t, h, map[string]any{
				"ClusterName": "dp-iam", "NodeType": "db.r6g.large", "ACLName": "iamacl",
			})
			c := dialResp(t, connectAddr(t, cl))

			token := presignIAMTokenWith(t, "dp-iam", "iamuser", "memorydb", tt.secret, time.Now().UTC())
			got := c.do(t, "AUTH", "iamuser", token)

			if tt.wantOK {
				assert.Equal(t, "+OK", got)
			} else {
				assert.True(t, strings.HasPrefix(got, "-WRONGPASS"), got)
			}
		})
	}
}
