package container

import (
	"archive/tar"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path"
	"strings"
)

// ErrDirListUnsupported is returned by ListDir when the runtime cannot read files out of a container.
var ErrDirListUnsupported = errors.New("listing container files is not supported by this runtime client")

// ErrPathNotFound is returned by ListDir when the directory does not exist in the container.
var ErrPathNotFound = errors.New("path not found in container")

// FileEntry is one file directly inside a container directory.
type FileEntry struct {
	Name string
	Mode fs.FileMode
}

// Executable reports whether the entry is a regular file with an execute bit set.
func (e FileEntry) Executable() bool { return e.Mode.IsRegular() && e.Mode.Perm()&0o111 != 0 }

// DirLister is implemented by runtimes that can list a container directory without running anything in it, so it
// works for images that ship no shell.
type DirLister interface {
	ListDir(ctx context.Context, containerID, dir string) ([]FileEntry, error)
}

// ListDir lists the files directly inside dir, read through the daemon's archive API.
func (r *DockerRuntime) ListDir(ctx context.Context, containerID, dir string) ([]FileEntry, error) {
	api, ok := r.docker.(CopyFromAPIClient)
	if !ok {
		return nil, ErrDirListUnsupported
	}

	rc, err := api.ContainerCopyFrom(ctx, containerID, dir)
	if err != nil {
		return nil, fmt.Errorf("list %q in container %q: %w", dir, containerID, err)
	}

	defer rc.Close()

	return directFiles(tar.NewReader(rc), path.Base(dir))
}

// directFiles keeps the entries one level under root in a docker archive of that directory.
func directFiles(tr *tar.Reader, root string) ([]FileEntry, error) {
	var out []FileEntry

	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return out, nil
		}

		if err != nil {
			return nil, fmt.Errorf("read archive: %w", err)
		}

		rel, ok := strings.CutPrefix(path.Clean(h.Name), root+"/")
		if !ok || rel == "" || strings.Contains(rel, "/") {
			continue
		}

		out = append(out, FileEntry{Name: rel, Mode: h.FileInfo().Mode()})
	}
}

// ListDir is unsupported: a Pod's filesystem is reachable only through exec, which the chart does not grant.
func (r *KubernetesRuntime) ListDir(context.Context, string, string) ([]FileEntry, error) {
	return nil, ErrDirListUnsupported
}
