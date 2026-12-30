package opensearch_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/opensearch/types"
	"github.com/golang-jwt/jwt/v5"
	osgo "github.com/opensearch-project/opensearch-go/v4"
	"github.com/opensearch-project/opensearch-go/v4/opensearchapi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func pemOf(t *testing.T, pub any) string {
	t.Helper()

	der, err := x509.MarshalPKIXPublicKey(pub)
	require.NoError(t, err)

	return string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}))
}

func bearerClient(t *testing.T, env *fgacEnv, token string) *opensearchapi.Client {
	t.Helper()

	c, err := opensearchapi.NewClient(opensearchapi.Config{Client: osgo.Config{
		Addresses: []string{env.url + "/opensearch/" + fgacRegion + "/" + fgacDomain},
		Header:    http.Header{"Authorization": []string{"Bearer " + token}},
	}})
	require.NoError(t, err)

	if closer, ok := c.Client.Transport.(io.Closer); ok {
		t.Cleanup(func() { _ = closer.Close() })
	}

	return c
}

func TestFGAC_JWTAuthentication(t *testing.T) {
	t.Parallel()

	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	otherKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	rsaDER, err := x509.MarshalPKIXPublicKey(&rsaKey.PublicKey)
	require.NoError(t, err)

	tests := []struct {
		sign       func() (string, error)
		name       string
		publicKey  string
		wantStatus int
	}{
		{
			name: "rsa pem roles array", publicKey: pemOf(t, &rsaKey.PublicKey), wantStatus: http.StatusOK,
			sign: func() (string, error) {
				return jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
					"sub": "carol", "grp": []string{"analysts"}, "exp": time.Now().Add(time.Hour).Unix(),
				}).SignedString(rsaKey)
			},
		},
		{
			name:       "bare base64 key roles csv",
			publicKey:  base64.StdEncoding.EncodeToString(rsaDER),
			wantStatus: http.StatusOK,
			sign: func() (string, error) {
				return jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
					"sub": "carol", "grp": "ops, analysts",
				}).SignedString(rsaKey)
			},
		},
		{
			name: "ecdsa key", publicKey: pemOf(t, &ecKey.PublicKey), wantStatus: http.StatusOK,
			sign: func() (string, error) {
				return jwt.NewWithClaims(jwt.SigningMethodES256, jwt.MapClaims{
					"sub": "carol", "grp": []string{"analysts"},
				}).SignedString(ecKey)
			},
		},
		{
			name: "role without grant", publicKey: pemOf(t, &rsaKey.PublicKey), wantStatus: http.StatusForbidden,
			sign: func() (string, error) {
				return jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
					"sub": "carol", "grp": []string{"nobody"},
				}).SignedString(rsaKey)
			},
		},
		{
			name:       "signed with another key",
			publicKey:  pemOf(t, &rsaKey.PublicKey),
			wantStatus: http.StatusUnauthorized,
			sign: func() (string, error) {
				return jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
					"sub": "carol", "grp": []string{"analysts"},
				}).SignedString(otherKey)
			},
		},
		{
			name: "expired", publicKey: pemOf(t, &rsaKey.PublicKey), wantStatus: http.StatusUnauthorized,
			sign: func() (string, error) {
				return jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
					"sub": "carol", "grp": []string{"analysts"}, "exp": time.Now().Add(-time.Hour).Unix(),
				}).SignedString(rsaKey)
			},
		},
		{
			name: "hmac with public key as secret", publicKey: pemOf(t, &rsaKey.PublicKey),
			wantStatus: http.StatusUnauthorized,
			sign: func() (string, error) {
				return jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
					"sub": "carol", "grp": []string{"analysts"},
				}).SignedString([]byte(pemOf(t, &rsaKey.PublicKey)))
			},
		},
		{
			name: "missing subject", publicKey: pemOf(t, &rsaKey.PublicKey), wantStatus: http.StatusUnauthorized,
			sign: func() (string, error) {
				return jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
					"grp": []string{"analysts"},
				}).SignedString(rsaKey)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newFGACEnv(t, nil)
			aso := masterOptions()
			aso.JWTOptions = &types.JWTOptionsInput{
				Enabled: aws.Bool(true), PublicKey: aws.String(tt.publicKey), RolesKey: aws.String("grp"),
			}
			env.createFGACDomain(t, fgacDomain, aso)

			admin := env.client(t, fgacDomain, "admin", fgacMasterPass, "")
			_, cerr := admin.Indices.Create(t.Context(), opensearchapi.IndicesCreateReq{Index: "logs-1"})
			require.NoError(t, cerr)
			indexDoc(t, admin, "logs-1", "1", map[string]any{"message": "hello"})

			secStatus(t, admin, http.MethodPut, "/_plugins/_security/api/rolesmapping/readall", map[string]any{
				"backend_roles": []string{"analysts"},
			}, http.StatusCreated)

			token, serr := tt.sign()
			require.NoError(t, serr)

			_, qerr := searchAll(t.Context(), bearerClient(t, env, token), "logs-1")
			if tt.wantStatus == http.StatusOK {
				require.NoError(t, qerr)

				return
			}

			if tt.wantStatus == http.StatusUnauthorized {
				require.ErrorContains(t, qerr, "status: 401")

				return
			}

			assert.Equal(t, tt.wantStatus, structErr(t, qerr).Status)
		})
	}
}
