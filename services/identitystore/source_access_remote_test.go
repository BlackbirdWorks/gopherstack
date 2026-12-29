package identitystore_test

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSourceAccess_PeerAddressForms(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		peer   string
		allow  string
		denied bool
	}{
		{"mapped cidr", "127.0.0.1:1234", "::ffff:127.0.0.0/104", false},
		{"mapped host prefix", "127.0.0.1:1234", "::ffff:127.0.0.1/128", false},
		{"mapped address", "127.0.0.1:1234", "::ffff:127.0.0.1", false},
		{"mapped peer v4 cidr", "[::ffff:127.0.0.1]:1234", "127.0.0.0/8", false},
		{"mapped cidr other host", "127.0.0.2:1234", "::ffff:127.0.0.1/128", true},
		{"zone cidr", "[fe80::1%eth0]:1234", "fe80::/10", false},
		{"zone exact", "[fe80::1%eth0]:1234", "fe80::1", false},
		{"zone other cidr", "[fe80::1%eth0]:1234", "fd00::/8", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			h := newTestHandler()
			call := func(op, remote string, body string) *httptest.ResponseRecorder {
				req := httptest.NewRequest(http.MethodPost, "/", bytes.NewBufferString(body))
				req.RemoteAddr = remote
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("X-Amz-Target", "AWSIdentityStore."+op)
				rec := httptest.NewRecorder()
				require.NoError(t, h.Handler()(echo.New().NewContext(req, rec)))

				return rec
			}

			mk := call("CreateGroup", "127.0.0.1:1", `{"IdentityStoreId":"`+testStoreID+`","DisplayName":"g"}`)
			require.Equal(t, http.StatusOK, mk.Code, mk.Body.String())

			upd := call("UpdateIdentityStore", "127.0.0.1:1",
				`{"IdentityStoreId":"`+testStoreID+`","NetworkConfiguration":`+
					`{"VpceAccessRequired":true,"ApiAllowSourceIps":["`+tt.allow+`"]}}`)
			require.Equal(t, http.StatusOK, upd.Code, upd.Body.String())

			rec := call("ListGroups", tt.peer, `{"IdentityStoreId":"`+testStoreID+`"}`)
			if tt.denied {
				assert.Contains(t, rec.Body.String(), "AccessDeniedException")
			} else {
				assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			}
		})
	}
}
