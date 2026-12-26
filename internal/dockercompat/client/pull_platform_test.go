package client_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/internal/dockercompat/api/types/image"
	"github.com/blackbirdworks/gopherstack/internal/dockercompat/client"
)

func TestImagePull_Platform(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		platform string
		want     string
	}{
		{name: "os and arch", platform: "linux/arm64", want: "linux/arm64"},
		{name: "variant kept", platform: "linux/arm/v6", want: "linux/arm/v6"},
		{name: "none", platform: "", want: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var got string

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				got = r.URL.Query().Get("platform")
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"status":"done"}` + "\n"))
			}))
			t.Cleanup(srv.Close)

			c, err := client.NewClientWithOpts(client.WithHost("tcp://" + strings.TrimPrefix(srv.URL, "http://")))
			require.NoError(t, err)
			t.Cleanup(func() { _ = c.Close() })

			rc, err := c.ImagePull(t.Context(), "img:1", image.PullOptions{Platform: tt.platform})
			require.NoError(t, err)
			require.NoError(t, rc.Close())

			assert.Equal(t, tt.want, got)
		})
	}
}

func TestImagePlatform(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"Id":"sha256:abc","Os":"linux","Architecture":"arm","Variant":"v6"}`))
	}))
	t.Cleanup(srv.Close)

	c, err := client.NewClientWithOpts(client.WithHost("tcp://" + strings.TrimPrefix(srv.URL, "http://")))
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })

	goos, arch, variant, err := c.ImagePlatform(t.Context(), "img:1")
	require.NoError(t, err)
	assert.Equal(t, []string{"linux", "arm", "v6"}, []string{goos, arch, variant})
}
