package container_test

import (
	"archive/tar"
	"bytes"
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/container"
)

type copyFromAPI struct {
	*mockAPI

	err     error
	archive []byte
}

func (c *copyFromAPI) ContainerCopyFrom(context.Context, string, string) (io.ReadCloser, error) {
	if c.err != nil {
		return nil, c.err
	}

	return io.NopCloser(bytes.NewReader(c.archive)), nil
}

func dirArchive(t *testing.T, entries []tar.Header) []byte {
	t.Helper()

	var buf bytes.Buffer

	tw := tar.NewWriter(&buf)

	for i := range entries {
		require.NoError(t, tw.WriteHeader(&entries[i]))

		if entries[i].Size > 0 {
			_, err := tw.Write(bytes.Repeat([]byte("x"), int(entries[i].Size)))
			require.NoError(t, err)
		}
	}

	require.NoError(t, tw.Close())

	return buf.Bytes()
}

func TestDockerRuntime_ListDir(t *testing.T) {
	t.Parallel()

	archive := []tar.Header{
		{Name: "extensions/", Typeflag: tar.TypeDir, Mode: 0o755},
		{Name: "extensions/alpha", Typeflag: tar.TypeReg, Mode: 0o755, Size: 1},
		{Name: "extensions/notes.txt", Typeflag: tar.TypeReg, Mode: 0o644, Size: 1},
		{Name: "extensions/sub/", Typeflag: tar.TypeDir, Mode: 0o755},
		{Name: "extensions/sub/nested", Typeflag: tar.TypeReg, Mode: 0o755, Size: 1},
	}

	tests := []struct {
		api     container.APIClient
		wantErr error
		name    string
		want    []string
	}{
		{
			name: "executables only",
			api:  &copyFromAPI{mockAPI: &mockAPI{}, archive: dirArchive(t, archive)},
			want: []string{"alpha"},
		},
		{
			name:    "missing directory",
			api:     &copyFromAPI{mockAPI: &mockAPI{}, err: container.ErrPathNotFound},
			wantErr: container.ErrPathNotFound,
		},
		{name: "unsupported client", api: &mockAPI{}, wantErr: container.ErrDirListUnsupported},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			entries, err := newRuntime(tt.api).ListDir(t.Context(), "cid", "/opt/extensions")
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)

			var got []string

			for _, e := range entries {
				if e.Executable() {
					got = append(got, e.Name)
				}
			}

			assert.Equal(t, tt.want, got)
		})
	}
}
