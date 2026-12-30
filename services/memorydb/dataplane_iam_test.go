package memorydb_test

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/memorydb"
)

func presignIAMToken(t *testing.T, cluster, user, service string, signedAt time.Time) string {
	t.Helper()

	return presignIAMTokenWith(t, cluster, user, service, "secret", signedAt)
}

func presignIAMTokenWith(t *testing.T, cluster, user, service, secret string, signedAt time.Time) string {
	t.Helper()

	q := url.Values{"Action": {"connect"}, "User": {user}, "X-Amz-Expires": {"900"}}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+cluster+"/?"+q.Encode(), nil)
	require.NoError(t, err)

	sum := sha256.Sum256(nil)
	signed, _, err := v4.NewSigner().PresignHTTP(
		t.Context(), aws.Credentials{AccessKeyID: "AKIDEXAMPLE", SecretAccessKey: secret},
		req, hex.EncodeToString(sum[:]), service, testRegion, signedAt,
	)
	require.NoError(t, err)

	return strings.TrimPrefix(signed, "http://")
}

func TestDataPlane_IAMAuth(t *testing.T) {
	t.Parallel()

	const denied = "-WRONGPASS"

	tests := []struct {
		name     string
		cluster  string
		user     string
		service  string
		raw      string
		wantAuth string
		age      time.Duration
	}{
		{name: "valid", cluster: "dp-iam", user: "iamuser", service: "memorydb", wantAuth: "+OK"},
		{name: "wrong_user", cluster: "dp-iam", user: "other", service: "memorydb", wantAuth: denied},
		{name: "wrong_cluster", cluster: "other-cluster", user: "iamuser", service: "memorydb", wantAuth: denied},
		{name: "wrong_service", cluster: "dp-iam", user: "iamuser", service: "elasticache", wantAuth: denied},
		{
			name:     "expired",
			cluster:  "dp-iam",
			user:     "iamuser",
			service:  "memorydb",
			age:      20 * time.Minute,
			wantAuth: denied,
		},
		{name: "future", cluster: "dp-iam", user: "iamuser", service: "memorydb", age: -time.Hour, wantAuth: denied},
		{name: "garbage", raw: "not-a-token", wantAuth: denied},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			h, _ := newDataPlaneHandler(t, memorydb.EngineEmbedded)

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

			token := tt.raw
			if token == "" {
				token = presignIAMToken(t, tt.cluster, tt.user, tt.service, time.Now().UTC().Add(-tt.age))
			}

			got := c.do(t, "AUTH", "iamuser", token)
			assert.True(t, strings.HasPrefix(got, tt.wantAuth), got)

			if tt.wantAuth == "+OK" {
				assert.Equal(t, "+OK", c.do(t, "SET", "k", "v"))
			} else {
				assert.True(t, strings.HasPrefix(c.do(t, "GET", "k"), "-NOAUTH"))
			}
		})
	}
}

func TestDataPlane_ClusterTopology(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		shards    int
		replicas  int
		wantNodes int
		wantSlots int
	}{
		{name: "single shard", shards: 1, replicas: 0, wantNodes: 1, wantSlots: 1},
		{name: "three shards with replicas", shards: 3, replicas: 1, wantNodes: 6, wantSlots: 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			h, _ := newDataPlaneHandler(t, memorydb.EngineEmbedded)
			cl := createClusterObj(t, h, map[string]any{
				"ClusterName": "dp-topo", "NodeType": "db.r6g.large", "ACLName": "open-access",
				"NumShards": tt.shards, "NumReplicasPerShard": tt.replicas,
			})

			addr := connectAddr(t, cl)
			assert.Equal(t, fmt.Sprintf("*%d", tt.wantSlots), dialResp(t, addr).do(t, "CLUSTER", "SLOTS"))
			assert.Equal(t, fmt.Sprintf("*%d", tt.wantSlots), dialResp(t, addr).do(t, "CLUSTER", "SHARDS"))
			assert.Equal(t, 12182, slotOf(t, addr, "foo"))
			assert.Equal(t, slotOf(t, addr, "{user1000}.following"), slotOf(t, addr, "{user1000}.followers"))

			nodes := dialResp(t, addr).do(t, "CLUSTER", "NODES")
			assert.Equal(t, tt.wantNodes, strings.Count(nodes, "connected"))
		})
	}
}

func slotOf(t *testing.T, addr, key string) int {
	t.Helper()

	n, err := strconv.Atoi(strings.TrimPrefix(dialResp(t, addr).do(t, "CLUSTER", "KEYSLOT", key), ":"))
	require.NoError(t, err)

	return n
}
