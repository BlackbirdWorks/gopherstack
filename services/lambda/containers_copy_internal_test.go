package lambda

import (
	"archive/zip"
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/container"
)

type copyRuntime struct {
	container.Runtime
	specs []container.Spec
}

func (r *copyRuntime) CopiesArchives() bool { return true }

func (r *copyRuntime) CreateAndStart(_ context.Context, spec container.Spec) (string, error) {
	r.specs = append(r.specs, spec)

	return "ctr-1", nil
}

func zipNames(t *testing.T, data []byte) map[string]string {
	t.Helper()

	zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	require.NoError(t, err)

	out := map[string]string{}

	for _, f := range zr.File {
		rc, openErr := f.Open()
		require.NoError(t, openErr)

		body, readErr := io.ReadAll(rc)
		require.NoError(t, readErr)
		require.NoError(t, rc.Close())

		out[f.Name] = string(body)
	}

	return out
}

func TestCodeDeliveryCopies(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		mode    string
		canCopy bool
		inside  bool
		want    bool
	}{
		{name: "auto on host", mode: "", canCopy: true},
		{name: "auto explicit on host", mode: "auto", canCopy: true},
		{name: "auto in container", mode: "auto", canCopy: true, inside: true, want: true},
		{name: "auto unset in container", canCopy: true, inside: true, want: true},
		{name: "copy on host", mode: "copy", canCopy: true, want: true},
		{name: "copy upper case", mode: "COPY", canCopy: true, want: true},
		{name: "mount in container", mode: "mount", canCopy: true, inside: true},
		{name: "cannot copy", mode: "copy", inside: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, codeDeliveryCopies(tt.mode, tt.canCopy, tt.inside))
		})
	}
}

func TestStartContainer_CodeDelivery(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		mode         string
		wantArchives []string
		wantMounts   int
	}{
		{name: "copy", mode: "copy", wantArchives: []string{"/var/task", "/opt"}},
		{name: "mount", mode: "mount", wantMounts: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rt := &copyRuntime{}
			st := DefaultSettings()
			st.CodeDelivery = tt.mode

			b := NewInMemoryBackend(rt, nil, st, "000000000000", "us-east-1")
			t.Cleanup(func() { b.Close(context.Background()) })

			layerARN := "arn:aws:lambda:us-east-1:000000000000:layer:lay:1"
			b.layers["lay"] = []*LayerVersion{{Version: 1, ZipData: archiveZip(t)}}

			fn := &FunctionConfiguration{
				FunctionName: "fn", PackageType: PackageTypeZip, Runtime: "provided.al2023", MemorySize: 128,
				ZipData: archiveZip(t), Layers: []*FunctionLayer{{Arn: layerARN}},
			}

			zipDir, layerDirs, id, err := b.startContainer(t.Context(), fn, nil, nil)
			require.NoError(t, err)

			t.Cleanup(func() {
				_ = os.RemoveAll(zipDir)

				for _, d := range layerDirs {
					_ = os.RemoveAll(d)
				}
			})

			assert.Equal(t, "ctr-1", id)
			require.Len(t, rt.specs, 1)

			spec := rt.specs[0]
			assert.Len(t, spec.Mounts, tt.wantMounts)

			dests := make([]string, 0, len(spec.Archives))

			for _, a := range spec.Archives {
				dests = append(dests, a.Dest)
				assert.Contains(t, zipNames(t, a.Zip), "index.py")
			}

			assert.ElementsMatch(t, tt.wantArchives, dests)

			if tt.mode == "copy" {
				assert.Empty(t, zipDir, "copy mode extracts no code directory")
			}
		})
	}
}

func TestZipDirectory(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "bin"), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "lib"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "bin", "run"), []byte("#!/bin/sh"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "lib", "data.txt"), []byte("d"), 0o644))
	require.NoError(t, os.Symlink("run", filepath.Join(dir, "link")))

	data, err := zipDirectory(dir)
	require.NoError(t, err)

	zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	require.NoError(t, err)

	modes := map[string]uint32{}
	for _, f := range zr.File {
		modes[f.Name] = uint32(f.Mode().Perm())
	}

	assert.Equal(t, uint32(0o755), modes["bin/run"])
	assert.Equal(t, uint32(0o644), modes["lib/data.txt"])
	assert.Contains(t, modes, "lib/")
	assert.Equal(t, "run", zipNames(t, data)["link"])
}
