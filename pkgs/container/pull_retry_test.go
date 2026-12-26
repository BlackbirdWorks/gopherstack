package container_test

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/internal/dockercompat/api/types/image"
	"github.com/blackbirdworks/gopherstack/pkgs/container"
)

var (
	errThrottled   = errors.New("toomanyrequests: rate limited")
	errNoManifest  = errors.New("no matching manifest for linux/arm64 in the manifest list entries")
	errPullFailure = errors.New("connection reset")
)

type scriptedPullAPI struct {
	*mockAPI

	script    []error
	platforms []string
	mu        sync.Mutex
}

func (s *scriptedPullAPI) ImagePull(_ context.Context, _ string, o image.PullOptions) (io.ReadCloser, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.platforms = append(s.platforms, o.Platform)

	if i := len(s.platforms) - 1; i < len(s.script) && s.script[i] != nil {
		return nil, s.script[i]
	}

	return io.NopCloser(strings.NewReader("")), nil
}

func (s *scriptedPullAPI) attempts() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return append([]string(nil), s.platforms...)
}

func TestDockerRuntime_PlatformPullRetry(t *testing.T) {
	t.Parallel()

	plat := nonNativePlatform()

	tests := []struct {
		wantErr      error
		name         string
		script       []error
		cancelAfter  int
		wantAttempts int
	}{
		{name: "transient then ok", script: []error{errThrottled, nil}, wantAttempts: 2},
		{name: "two transient then ok", script: []error{errThrottled, errPullFailure, nil}, wantAttempts: 3},
		{name: "always fails", script: []error{errThrottled, errThrottled, errThrottled}, wantErr: errThrottled,
			wantAttempts: 3},
		{name: "unsupported platform not retried", script: []error{errNoManifest},
			wantErr: container.ErrPlatformUnsupported, wantAttempts: 1},
		{name: "cancel during backoff", script: []error{errThrottled, nil}, cancelAfter: 1,
			wantErr: errThrottled, wantAttempts: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				api := &scriptedPullAPI{mockAPI: &mockAPI{}, script: tt.script}
				rt := newRuntime(api)

				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()

				done := make(chan error, 1)

				go func() {
					_, err := rt.CreateAndStart(ctx, container.Spec{Image: "img", Platform: plat})
					done <- err
				}()

				if tt.cancelAfter > 0 {
					synctest.Wait()
					cancel()
				}

				err := <-done

				if tt.wantErr != nil {
					require.ErrorIs(t, err, tt.wantErr)
				} else {
					require.NoError(t, err)
				}

				got := api.attempts()
				assert.Len(t, got, tt.wantAttempts)

				for _, p := range got {
					assert.Equal(t, plat, p)
				}
			})
		})
	}
}
