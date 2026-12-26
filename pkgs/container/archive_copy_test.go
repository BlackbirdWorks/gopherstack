package container_test

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	dockercontainer "github.com/blackbirdworks/gopherstack/internal/dockercompat/api/types/container"
	"github.com/blackbirdworks/gopherstack/internal/dockercompat/api/types/image"

	"github.com/blackbirdworks/gopherstack/pkgs/container"
)

type zipEntry struct {
	name   string
	body   string
	mode   uint32
	symlnk bool
	isDir  bool
}

func buildZip(t *testing.T, entries []zipEntry) []byte {
	t.Helper()

	var buf bytes.Buffer

	zw := zip.NewWriter(&buf)

	for _, e := range entries {
		hdr := &zip.FileHeader{Name: e.name, Method: zip.Deflate}

		switch {
		case e.isDir:
			hdr.SetMode(fs.ModeDir | 0o755)
		case e.symlnk:
			hdr.SetMode(fs.ModeSymlink | 0o777)
		default:
			hdr.SetMode(fs.FileMode(e.mode))
		}

		w, err := zw.CreateHeader(hdr)
		require.NoError(t, err)

		_, err = w.Write([]byte(e.body))
		require.NoError(t, err)
	}

	require.NoError(t, zw.Close())

	return buf.Bytes()
}

type tarEntry struct {
	link string
	body string
	mode int64
	typ  byte
}

func readTar(t *testing.T, data []byte) map[string]tarEntry {
	t.Helper()

	out := map[string]tarEntry{}
	tr := tar.NewReader(bytes.NewReader(data))

	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return out
		}

		require.NoError(t, err)

		body, err := io.ReadAll(tr)
		require.NoError(t, err)

		out[hdr.Name] = tarEntry{typ: hdr.Typeflag, link: hdr.Linkname, body: string(body), mode: hdr.Mode}
	}
}

func TestZipToTar(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want    map[string]tarEntry
		name    string
		entries []zipEntry
		wantErr bool
	}{
		{
			name: "modes and nesting",
			entries: []zipEntry{
				{name: "bootstrap", body: "#!/bin/sh", mode: 0o755},
				{name: "lib/", isDir: true},
				{name: "lib/deep/conf.json", body: "{}", mode: 0o600},
			},
			want: map[string]tarEntry{
				"bootstrap":          {typ: tar.TypeReg, body: "#!/bin/sh", mode: 0o755},
				"lib/":               {typ: tar.TypeDir, mode: 0o755},
				"lib/deep/conf.json": {typ: tar.TypeReg, body: "{}", mode: 0o600},
			},
		},
		{
			name:    "symlink",
			entries: []zipEntry{{name: "link", body: "target", symlnk: true}},
			want:    map[string]tarEntry{"link": {typ: tar.TypeSymlink, link: "target", mode: 0o777}},
		},
		{
			name:    "zero mode defaults",
			entries: []zipEntry{{name: "f.txt", body: "x"}},
			want:    map[string]tarEntry{"f.txt": {typ: tar.TypeReg, body: "x", mode: 0o644}},
		},
		{name: "parent escape", entries: []zipEntry{{name: "../evil", body: "x", mode: 0o644}}, wantErr: true},
		{name: "absolute", entries: []zipEntry{{name: "/etc/evil", body: "x", mode: 0o644}}, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := container.ZipToTar(buildZip(t, tt.entries))
			if tt.wantErr {
				require.ErrorIs(t, err, container.ErrUnsafeArchive)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, readTar(t, got))
		})
	}
}

type copyAPI struct {
	*mockAPI

	copyErr error
	copied  map[string][]byte
	events  []string
}

func (c *copyAPI) ContainerCopyTo(_ context.Context, _, dest string, r io.Reader) error {
	c.events = append(c.events, "copy")

	if c.copyErr != nil {
		return c.copyErr
	}

	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}

	c.copied[dest] = data

	return nil
}

func (c *copyAPI) ContainerStart(ctx context.Context, id string, o dockercontainer.StartOptions) error {
	c.events = append(c.events, "start")

	return c.mockAPI.ContainerStart(ctx, id, o)
}

func TestDockerRuntime_CreateAndStartArchives(t *testing.T) {
	t.Parallel()

	zipData := buildZip(t, []zipEntry{{name: "bootstrap", body: "x", mode: 0o755}})

	tests := []struct {
		copyErr    error
		wantErr    error
		name       string
		wantEvents []string
		noCopy     bool
	}{
		{name: "copied before start", wantEvents: []string{"copy", "copy", "start"}},
		{name: "copy failure", copyErr: errCreateFailed, wantErr: errCreateFailed, wantEvents: []string{"copy"}},
		{name: "unsupported client", noCopy: true, wantErr: container.ErrArchivesUnsupported},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			spec := container.Spec{
				Image: "img",
				Archives: []container.Archive{
					{Dest: "/var/task", Zip: zipData},
					{Dest: "/opt", Zip: zipData},
				},
			}

			if tt.noCopy {
				rt := newRuntime(&mockAPI{images: []image.Summary{{ID: "sha256:abc"}}})
				assert.False(t, rt.CopiesArchives())

				_, err := rt.CreateAndStart(t.Context(), spec)
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			api := &copyAPI{
				mockAPI: &mockAPI{images: []image.Summary{{ID: "sha256:abc"}}},
				copyErr: tt.copyErr,
				copied:  map[string][]byte{},
			}
			rt := newRuntime(api)
			assert.True(t, rt.CopiesArchives())

			id, err := rt.CreateAndStart(t.Context(), spec)
			assert.Equal(t, tt.wantEvents, api.events)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Empty(t, id)

				return
			}

			require.NoError(t, err)
			assert.NotEmpty(t, id)
			assert.Contains(t, readTar(t, api.copied["/var/task"]), "bootstrap")
			assert.Contains(t, api.copied, "/opt")
		})
	}
}
