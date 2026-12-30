package lambda

import (
	"archive/zip"
	"bytes"
	"context"
	"errors"
	"maps"
	"os"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/container"
)

type archiveRuntime struct {
	container.Runtime
	specs    []container.Spec
	delivers bool
}

func (r *archiveRuntime) DeliversArchives() bool { return r.delivers }

func (r *archiveRuntime) CreateAndStart(_ context.Context, spec container.Spec) (string, error) {
	r.specs = append(r.specs, spec)

	return "pod-1", nil
}

func archiveZip(t *testing.T) []byte {
	t.Helper()

	var buf bytes.Buffer

	zw := zip.NewWriter(&buf)
	f, err := zw.Create("index.py")
	require.NoError(t, err)

	_, err = f.Write([]byte("x"))
	require.NoError(t, err)
	require.NoError(t, zw.Close())

	return buf.Bytes()
}

func TestStartContainer_ArchiveRuntime(t *testing.T) {
	t.Parallel()

	tests := []struct {
		check   func(*testing.T, container.Spec)
		fn      func([]byte) *FunctionConfiguration
		name    string
		wantErr bool
	}{
		{
			name: "zip function",
			fn: func(z []byte) *FunctionConfiguration {
				return &FunctionConfiguration{
					FunctionName: "my_fn", PackageType: PackageTypeZip, Runtime: "python3.12",
					Handler: "index.handler", MemorySize: 256, ZipData: z,
				}
			},
			check: func(t *testing.T, s container.Spec) {
				t.Helper()
				assert.Equal(t, baseImageForRuntime("python3.12"), s.Image)
				assert.Equal(t, []string{"index.handler"}, s.Cmd)
				assert.Equal(t, int64(256<<20), s.MemoryBytes)
				assert.Empty(t, s.Mounts)
				require.Len(t, s.Archives, 1)
				assert.Equal(t, "/var/task", s.Archives[0].Dest)
			},
		},
		{
			name: "custom runtime",
			fn: func(z []byte) *FunctionConfiguration {
				return &FunctionConfiguration{
					FunctionName: "fn",
					PackageType:  PackageTypeZip,
					Runtime:      "provided.al2023",
					MemorySize:   128,
					ZipData:      z,
				}
			},
			check: func(t *testing.T, s container.Spec) {
				t.Helper()
				assert.Equal(t, []string{"/var/task/bootstrap"}, s.Entrypoint)
				assert.Empty(t, s.Cmd)
			},
		},
		{
			name: "image function",
			fn: func([]byte) *FunctionConfiguration {
				return &FunctionConfiguration{
					FunctionName: "fn",
					PackageType:  PackageTypeImage,
					ImageURI:     "repo/img:1",
					MemorySize:   128,
				}
			},
			check: func(t *testing.T, s container.Spec) {
				t.Helper()
				assert.Equal(t, "repo/img:1", s.Image)
				assert.Empty(t, s.Archives)
			},
		},
		{
			name:    "no code",
			wantErr: true,
			fn: func([]byte) *FunctionConfiguration {
				return &FunctionConfiguration{
					FunctionName: "fn",
					PackageType:  PackageTypeZip,
					Runtime:      "python3.12",
					MemorySize:   128,
				}
			},
		},
		{
			name:    "unknown runtime",
			wantErr: true,
			fn: func(z []byte) *FunctionConfiguration {
				return &FunctionConfiguration{
					FunctionName: "fn",
					PackageType:  PackageTypeZip,
					Runtime:      "nope1",
					MemorySize:   128,
					ZipData:      z,
				}
			},
		},
		{
			name:    "efs refused",
			wantErr: true,
			fn: func(z []byte) *FunctionConfiguration {
				return &FunctionConfiguration{
					FunctionName: "fn",
					PackageType:  PackageTypeZip,
					Runtime:      "python3.12",
					MemorySize:   128,
					ZipData:      z,
					FileSystemConfigs: []*FileSystemConfig{
						{Arn: "arn:aws:elasticfilesystem:::access-point/x", LocalMountPath: "/mnt/x"},
					},
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rt := &archiveRuntime{delivers: true}
			b := NewInMemoryBackend(rt, nil, DefaultSettings(), "000000000000", "us-east-1")
			t.Cleanup(func() { b.Close(context.Background()) })

			zipDir, layerDirs, id, err := b.startContainer(t.Context(), tt.fn(archiveZip(t)), []string{"K=V"}, nil)
			if tt.wantErr {
				require.Error(t, err)
				assert.Empty(t, rt.specs)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, "pod-1", id)
			assert.Empty(t, zipDir)
			assert.Empty(t, layerDirs)
			require.Len(t, rt.specs, 1)
			assert.Equal(t, []string{"K=V"}, rt.specs[0].Env)
			tt.check(t, rt.specs[0])
		})
	}
}

func TestDeliversArchives(t *testing.T) {
	t.Parallel()

	tests := []struct {
		rt   container.Runtime
		name string
		want bool
	}{
		{name: "nil runtime", rt: nil},
		{name: "plain runtime", rt: &archiveRuntime{}},
		{name: "archive runtime", rt: &archiveRuntime{delivers: true}, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := NewInMemoryBackend(tt.rt, nil, DefaultSettings(), "000000000000", "us-east-1")
			t.Cleanup(func() { b.Close(context.Background()) })

			assert.Equal(t, tt.want, b.deliversArchives())
		})
	}
}

func layerZip(t *testing.T, files map[string]os.FileMode) []byte {
	t.Helper()

	var buf bytes.Buffer

	zw := zip.NewWriter(&buf)

	for name, mode := range files {
		h := &zip.FileHeader{Name: name, Method: zip.Store}
		h.SetMode(mode)

		w, err := zw.CreateHeader(h)
		require.NoError(t, err)

		_, err = w.Write([]byte("x"))
		require.NoError(t, err)
	}

	require.NoError(t, zw.Close())

	return buf.Bytes()
}

func TestStartContainer_ArchiveRuntimeLayersAndFlags(t *testing.T) {
	t.Parallel()

	const layerARN = "arn:aws:lambda:us-east-1:000000000000:layer:ext:1"

	tests := []struct {
		check     func(*testing.T, container.Spec, *runtimeServer)
		layerZip  map[string]os.FileMode
		name      string
		flags     string
		hasLayers bool
	}{
		{
			name:      "extension layer wraps entrypoint",
			hasLayers: true,
			layerZip: map[string]os.FileMode{
				"extensions/ext-a": 0o755,
				"extensions/notes": 0o644,
				"python/x.py":      0o644,
			},
			check: func(t *testing.T, s container.Spec, srv *runtimeServer) {
				t.Helper()
				assert.Equal(t, []string{
					"/bin/sh", "-c", extensionLauncherShell, "launcher", "/lambda-entrypoint.sh",
				}, s.Entrypoint)
				assert.Equal(t, []string{"index.handler"}, s.Cmd)
				assert.Contains(t, srv.exts.externalNames, "ext-a")
				assert.NotContains(t, srv.exts.externalNames, "notes")
			},
		},
		{
			name:      "layer without extensions",
			hasLayers: true,
			layerZip:  map[string]os.FileMode{"python/x.py": 0o644},
			check: func(t *testing.T, s container.Spec, srv *runtimeServer) {
				t.Helper()
				assert.Empty(t, s.Entrypoint)
				assert.Empty(t, srv.exts.externalNames)
			},
		},
		{
			name:  "platform flag wins over the architecture default",
			flags: "--platform linux/arm64",
			check: func(t *testing.T, s container.Spec, _ *runtimeServer) {
				t.Helper()
				assert.Equal(t, "linux/arm64", s.Platform)
			},
		},
		{
			name:  "docker flags keep portable options",
			flags: "-e A=b --dns 10.0.0.9 --add-host h:1.2.3.4 -m 512m -v /host:/mnt/x --network custom",
			check: func(t *testing.T, s container.Spec, _ *runtimeServer) {
				t.Helper()
				assert.Contains(t, s.Env, "A=b")
				assert.Equal(t, []string{"10.0.0.9"}, s.DNS)
				assert.Equal(t, []string{"h:1.2.3.4"}, s.ExtraHosts)
				assert.Equal(t, int64(512<<20), s.MemoryBytes)
				assert.Empty(t, s.Mounts)
				assert.Empty(t, s.Network)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rt := &archiveRuntime{delivers: true}
			settings := DefaultSettings()
			settings.DockerFlags = tt.flags
			b := NewInMemoryBackend(rt, nil, settings, "000000000000", "us-east-1")
			t.Cleanup(func() { b.Close(context.Background()) })

			fn := &FunctionConfiguration{
				FunctionName: "fn", PackageType: PackageTypeZip, Runtime: "python3.12",
				Handler: "index.handler", MemorySize: 128, ZipData: archiveZip(t),
			}

			if tt.hasLayers {
				b.layers = map[string][]*LayerVersion{"ext": {{Version: 1, ZipData: layerZip(t, tt.layerZip)}}}
				fn.Layers = []*FunctionLayer{{Arn: layerARN}}
			}

			srv := newRuntimeServer(0)
			t.Cleanup(func() { srv.stop(context.Background()) })

			srv.exts.holdInit()

			_, _, _, err := b.startContainer(t.Context(), fn, nil, srv)
			require.NoError(t, err)
			require.Len(t, rt.specs, 1)
			tt.check(t, rt.specs[0], srv)
		})
	}
}

func TestEffectiveExtensions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		layers []map[string]os.FileMode
		want   []string
	}{
		{name: "executable", layers: []map[string]os.FileMode{{"extensions/a": 0o755}}, want: []string{"a"}},
		{name: "later non executable wins", layers: []map[string]os.FileMode{
			{"extensions/a": 0o755}, {"extensions/a": 0o644},
		}},
		{name: "later executable wins", layers: []map[string]os.FileMode{
			{"extensions/a": 0o644}, {"extensions/a": 0o755},
		}, want: []string{"a"}},
		{name: "dot segments", layers: []map[string]os.FileMode{
			{"./extensions/a": 0o755, "extensions/./b": 0o755},
		}, want: []string{"a", "b"}},
		{
			name:   "dotfile stays out",
			layers: []map[string]os.FileMode{{"extensions/.agent": 0o755, "extensions/agent": 0o755}},
			want:   []string{"agent"},
		},
		{name: "nested stays out", layers: []map[string]os.FileMode{{"extensions/sub/a": 0o755}}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var zips [][]byte
			for _, l := range tt.layers {
				zips = append(zips, layerZip(t, l))
			}

			assert.Equal(t, tt.want, effectiveExtensions(zips))
		})
	}
}

type execArchiveRuntime struct {
	createErr error
	listing   string

	archiveRuntime
}

var errCreateBoom = errors.New("boom")

func (r *execArchiveRuntime) CreateAndStart(ctx context.Context, spec container.Spec) (string, error) {
	if r.createErr != nil {
		return "", r.createErr
	}

	return r.archiveRuntime.CreateAndStart(ctx, spec)
}

func (r *execArchiveRuntime) Exec(_ context.Context, _ string, cmd []string) (container.ExecResult, error) {
	if len(cmd) == 3 && cmd[2] == imageExtensionListScript {
		return container.ExecResult{Stdout: r.listing}, nil
	}

	return container.ExecResult{}, nil
}

func TestStartContainer_ArchiveRuntimeImageExtensions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		createErr error
		name      string
		listing   string
		want      []string
	}{
		{name: "extensions listed", listing: "ext-a\next-b\n", want: []string{"ext-a", "ext-b"}},
		{name: "none", listing: ""},
		{name: "create fails", listing: "ext-a\n", createErr: errCreateBoom},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rt := &execArchiveRuntime{
				listing: tt.listing, createErr: tt.createErr, delivers: true,
			}
			b := NewInMemoryBackend(rt, nil, DefaultSettings(), "000000000000", "us-east-1")
			t.Cleanup(func() { b.Close(context.Background()) })

			fn := &FunctionConfiguration{
				FunctionName: "img", PackageType: PackageTypeImage, ImageURI: "repo/img:1", MemorySize: 128,
			}

			srv := newRuntimeServer(0)
			t.Cleanup(func() { srv.stop(context.Background()) })

			_, _, _, err := b.startContainer(t.Context(), fn, nil, srv)
			if tt.createErr != nil {
				require.ErrorIs(t, err, tt.createErr)
			} else {
				require.NoError(t, err)
			}

			srv.exts.mu.RLock("test")
			names, holding := slices.Sorted(maps.Keys(srv.exts.externalNames)), srv.exts.holding
			srv.exts.mu.RUnlock()

			assert.Equal(t, tt.want, names)
			assert.False(t, holding, "init is never left held")
		})
	}
}
