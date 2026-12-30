package iotdataplane_test

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/iotdataplane"
)

var errDeniedByAuthorizer = errors.New("denied")

type fakePublishAuthorizer struct {
	err     error
	headers map[string]string
	name    string
	topic   string
}

func (f *fakePublishAuthorizer) AuthorizeHTTPPublish(
	_ context.Context, name string, headers map[string]string, _, topic string,
) error {
	f.name, f.headers, f.topic = name, headers, topic

	return f.err
}

func TestHandler_PublishCustomAuthorizer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		authErr    error
		name       string
		header     string
		wantCode   int
		unwired    bool
		wantCalled bool
	}{
		{name: "allowed", header: "my-auth", wantCode: http.StatusOK, wantCalled: true},
		{
			name:       "denied",
			header:     "my-auth",
			authErr:    errDeniedByAuthorizer,
			wantCode:   http.StatusUnauthorized,
			wantCalled: true,
		},
		{name: "no authorizer wired", header: "my-auth", unwired: true, wantCode: http.StatusUnauthorized},
		{name: "no custom header", wantCode: http.StatusOK},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			backend := iotdataplane.NewInMemoryBackend()
			auth := &fakePublishAuthorizer{err: tt.authErr}

			if !tt.unwired {
				backend.SetPublishAuthorizer(auth)
			}

			headers := map[string]string{"X-Token": "tok"}
			if tt.header != "" {
				headers["X-Amz-CustomAuthorizer-Name"] = tt.header
			}

			rec := doRequestHeaders(t, iotdataplane.NewHandler(backend), "/topics/devices/one", []byte("hi"), headers)

			assert.Equal(t, tt.wantCode, rec.Code)

			if tt.wantCode == http.StatusUnauthorized {
				assert.Equal(t, "UnauthorizedException", rec.Header().Get("X-Amzn-Errortype"))
			}

			if tt.wantCalled {
				assert.Equal(t, tt.header, auth.name)
				assert.Equal(t, "devices/one", auth.topic)
				require.Equal(t, "tok", auth.headers["x-token"])
			}
		})
	}
}
