package container_test

import (
	"context"
	"errors"
	"io"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	dockercontainer "github.com/blackbirdworks/gopherstack/internal/dockercompat/api/types/container"
	"github.com/blackbirdworks/gopherstack/internal/dockercompat/api/types/image"
	"github.com/blackbirdworks/gopherstack/pkgs/container"
)

var errExecFormat = errors.New("exec /var/runtime/bootstrap: exec format error")

type platformAPI struct {
	startFail error
	*mockAPI

	local   [3]string
	pulled  []string
	created []any
}

func (p *platformAPI) ImagePull(_ context.Context, _ string, o image.PullOptions) (io.ReadCloser, error) {
	p.pulled = append(p.pulled, o.Platform)

	parts := strings.Split(o.Platform, "/")
	p.local = [3]string{}
	copy(p.local[:], parts)

	p.images = []image.Summary{{ID: "sha256:abc"}}

	return io.NopCloser(strings.NewReader("")), nil
}

func (p *platformAPI) ImagePlatform(context.Context, string) (string, string, string, error) {
	return p.local[0], p.local[1], p.local[2], nil
}

func (p *platformAPI) ContainerCreate(
	ctx context.Context,
	cfg *dockercontainer.Config,
	host *dockercontainer.HostConfig,
	nw any,
	platform any,
	name string,
) (dockercontainer.CreateResponse, error) {
	p.created = append(p.created, platform)

	return p.mockAPI.ContainerCreate(ctx, cfg, host, nw, platform, name)
}

func (p *platformAPI) ContainerStart(context.Context, string, dockercontainer.StartOptions) error {
	return p.startFail
}

func nonNativePlatform() string {
	if runtime.GOARCH == "arm64" {
		return "linux/amd64"
	}

	return "linux/arm64"
}

func TestDockerRuntime_CreateAndStartPlatform(t *testing.T) {
	t.Parallel()

	tests := []struct {
		startFail  error
		wantErr    error
		name       string
		platform   string
		wantPulled []string
	}{
		{name: "arm64 pulled for platform", platform: nonNativePlatform(), wantPulled: []string{nonNativePlatform()}},
		{name: "no platform uses local image", platform: ""},
		{name: "native platform uses local image", platform: "linux/" + runtime.GOARCH},
		{name: "exec format error", platform: nonNativePlatform(), startFail: errExecFormat,
			wantErr: container.ErrPlatformUnsupported, wantPulled: []string{nonNativePlatform()}},
		{name: "unrelated start error", platform: nonNativePlatform(), startFail: errStartFailed,
			wantErr: errStartFailed, wantPulled: []string{nonNativePlatform()}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			api := &platformAPI{
				mockAPI:   &mockAPI{images: []image.Summary{{ID: "sha256:abc"}}},
				startFail: tt.startFail,
				local:     [3]string{"linux", runtime.GOARCH},
			}
			rt := newRuntime(api)

			_, err := rt.CreateAndStart(t.Context(), container.Spec{Image: "img", Platform: tt.platform})

			assert.Equal(t, tt.wantPulled, api.pulled)
			require.Len(t, api.created, 1)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				if errors.Is(err, container.ErrPlatformUnsupported) {
					assert.ErrorContains(t, err, tt.platform)
				}

				return
			}

			require.NoError(t, err)
		})
	}
}

func TestDockerRuntime_EnsureImagePlatform(t *testing.T) {
	t.Parallel()

	native := "linux/" + runtime.GOARCH

	tests := []struct {
		local      [3]string
		name       string
		request    string
		wantPulled []string
		cached     bool
	}{
		{name: "native request cached other arch", request: native, cached: true,
			local: [3]string{"linux", otherArch()}, wantPulled: []string{native}},
		{name: "same platform reused", request: nonNativePlatform(), cached: true,
			local: platformParts(nonNativePlatform())},
		{name: "other platform repulled", request: nonNativePlatform(), cached: true,
			local: [3]string{"linux", runtime.GOARCH}, wantPulled: []string{nonNativePlatform()}},
		{name: "variant mismatch", request: "linux/arm/v6", cached: true,
			local: [3]string{"linux", "arm", "v7"}, wantPulled: []string{"linux/arm/v6"}},
		{name: "variant unspecified locally", request: "linux/arm/v6", cached: true,
			local: [3]string{"linux", "arm"}},
		{name: "not cached", request: nonNativePlatform(), wantPulled: []string{nonNativePlatform()}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			api := &platformAPI{mockAPI: &mockAPI{}, local: tt.local}
			if tt.cached {
				api.images = []image.Summary{{ID: "sha256:abc"}}
			}

			rt := newRuntime(api)

			_, err := rt.CreateAndStart(t.Context(), container.Spec{Image: "img", Platform: tt.request})
			require.NoError(t, err)
			assert.Equal(t, tt.wantPulled, api.pulled)
		})
	}
}

func TestDockerRuntime_EnsureImageRepullsAfterRemoval(t *testing.T) {
	t.Parallel()

	api := &platformAPI{mockAPI: &mockAPI{}}
	rt := newRuntime(api)
	spec := container.Spec{Image: "img", Platform: nonNativePlatform()}

	for range 2 {
		_, err := rt.CreateAndStart(t.Context(), spec)
		require.NoError(t, err)
	}

	assert.Equal(t, []string{nonNativePlatform()}, api.pulled)

	api.images = nil

	_, err := rt.CreateAndStart(t.Context(), spec)
	require.NoError(t, err)
	assert.Equal(t, []string{nonNativePlatform(), nonNativePlatform()}, api.pulled)
}

func otherArch() string {
	if runtime.GOARCH == "arm64" {
		return "amd64"
	}

	return "arm64"
}

func platformParts(p string) [3]string {
	var out [3]string

	copy(out[:], strings.Split(p, "/"))

	return out
}

func TestPlatformExitError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		platform string
		output   string
		wantErr  bool
	}{
		{
			name: "foreign exec format", platform: nonNativePlatform(),
			output: "exec /bootstrap: exec format error\n", wantErr: true,
		},
		{name: "foreign other output", platform: nonNativePlatform(), output: "segfault\n"},
		{name: "native exec format", platform: "linux/" + runtime.GOARCH, output: "exec format error\n"},
		{name: "no platform", output: "exec format error\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := container.PlatformExitError(tt.platform, tt.output)
			if !tt.wantErr {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, container.ErrPlatformUnsupported)
			assert.ErrorContains(t, err, tt.platform)
		})
	}
}
