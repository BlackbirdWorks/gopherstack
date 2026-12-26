package container

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"fmt"
	"io"
	"io/fs"
	"path"
	"strings"
)

const (
	defaultFileMode = 0o644
	defaultDirMode  = 0o755
	symlinkMode     = 0o777
)

// ZipToTar converts a zip to a tar stream rooted at ".", keeping file modes and symlinks; entries that are
// absolute or escape the root yield ErrUnsafeArchive.
func ZipToTar(zipData []byte) ([]byte, error) {
	zr, err := zip.NewReader(bytes.NewReader(zipData), int64(len(zipData)))
	if err != nil {
		return nil, fmt.Errorf("open zip: %w", err)
	}

	var buf bytes.Buffer

	tw := tar.NewWriter(&buf)

	for _, f := range zr.File {
		if err = writeTarEntry(tw, f); err != nil {
			return nil, err
		}
	}

	if err = tw.Close(); err != nil {
		return nil, fmt.Errorf("close tar: %w", err)
	}

	return buf.Bytes(), nil
}

func writeTarEntry(tw *tar.Writer, f *zip.File) error {
	name := path.Clean(strings.ReplaceAll(f.Name, "\\", "/"))
	if name == "." {
		return nil
	}

	if path.IsAbs(name) || name == ".." || strings.HasPrefix(name, "../") {
		return fmt.Errorf("%w: %q", ErrUnsafeArchive, f.Name)
	}

	mode := f.Mode()

	return writeTarBody(tw, f, name, mode, int64(mode.Perm()))
}

func writeTarBody(tw *tar.Writer, f *zip.File, name string, mode fs.FileMode, perm int64) error {
	hdr := &tar.Header{Name: name, Mode: perm, ModTime: f.Modified}

	switch {
	case mode.IsDir():
		if perm == 0 {
			hdr.Mode = defaultDirMode
		}

		hdr.Typeflag = tar.TypeDir
		hdr.Name += "/"

		return tw.WriteHeader(hdr)
	case mode&fs.ModeSymlink != 0:
		target, err := readZipEntry(f)
		if err != nil {
			return err
		}

		hdr.Typeflag = tar.TypeSymlink
		hdr.Linkname = string(target)
		hdr.Mode = symlinkMode

		return tw.WriteHeader(hdr)
	case mode.IsRegular():
		if perm == 0 {
			hdr.Mode = defaultFileMode
		}

		body, err := readZipEntry(f)
		if err != nil {
			return err
		}

		hdr.Typeflag = tar.TypeReg
		hdr.Size = int64(len(body))

		if err = tw.WriteHeader(hdr); err != nil {
			return fmt.Errorf("tar header %q: %w", name, err)
		}

		_, err = tw.Write(body)

		return err
	default:
		return nil
	}
}

func readZipEntry(f *zip.File) ([]byte, error) {
	rc, err := f.Open()
	if err != nil {
		return nil, fmt.Errorf("open zip entry %q: %w", f.Name, err)
	}
	defer rc.Close()

	body, err := io.ReadAll(rc)
	if err != nil {
		return nil, fmt.Errorf("read zip entry %q: %w", f.Name, err)
	}

	return body, nil
}
