package credcheck_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/credcheck"
)

func TestParseKeys(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		want map[string]string
		in   []string
	}{
		{name: "plain", in: []string{"A,B"}, want: map[string]string{"A": "", "B": ""}},
		{name: "secret", in: []string{"A:s", "B"}, want: map[string]string{"A": "s", "B": ""}},
		{name: "empty", in: []string{" , "}, want: map[string]string{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, credcheck.ParseKeys(tt.in))
		})
	}
}

func TestLookupResolver(t *testing.T) {
	t.Parallel()

	s := credcheck.New(true, map[string]string{"A": "sa"})
	s.SetResolver(func(id, _ string) (string, bool) {
		if id != "IAMKEY" {
			return "", false
		}

		return "rs", true
	})

	tests := []struct {
		name   string
		id     string
		secret string
		ok     bool
	}{
		{name: "configured", id: "A", secret: "sa", ok: true},
		{name: "resolved", id: "IAMKEY", secret: "rs", ok: true},
		{name: "unknown", id: "Z"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			secret, ok := s.Lookup(tt.id, "")
			assert.Equal(t, tt.secret, secret)
			assert.Equal(t, tt.ok, ok)
		})
	}
}

func TestRoutes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		method string
		url    string
		body   string
		want   []string
		status int
	}{
		{name: "list", method: http.MethodGet, url: credcheck.RoutePath, status: 200, want: []string{"A"}},
		{
			name: "add", method: http.MethodPost, url: credcheck.RoutePath,
			body: `{"accessKeyId":"B","secretAccessKey":"x"}`, status: 200, want: []string{"A", "B"},
		},
		{
			name: "replace", method: http.MethodPut, url: credcheck.RoutePath,
			body: `{"keys":[{"accessKeyId":"C"}]}`, status: 200, want: []string{"C"},
		},
		{name: "delete", method: http.MethodDelete, url: credcheck.RoutePath + "?accessKeyId=A", status: 200},
		{name: "delete missing", method: http.MethodDelete, url: credcheck.RoutePath + "?accessKeyId=Q", status: 404},
		{name: "add invalid", method: http.MethodPost, url: credcheck.RoutePath, body: `{}`, status: 400},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			s := credcheck.New(true, map[string]string{"A": ""})
			e := echo.New()
			credcheck.RegisterRoutes(e, s)

			req := httptest.NewRequest(tt.method, tt.url, strings.NewReader(tt.body))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			e.ServeHTTP(rec, req)

			require.Equal(t, tt.status, rec.Code, rec.Body.String())

			for _, id := range tt.want {
				assert.Contains(t, rec.Body.String(), `"accessKeyId":"`+id+`"`)
			}
		})
	}
}
