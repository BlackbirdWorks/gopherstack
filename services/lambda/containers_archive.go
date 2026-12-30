package lambda

import (
	"archive/zip"
	"bytes"
	"context"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/google/uuid"

	"github.com/blackbirdworks/gopherstack/pkgs/container"
)

const (
	codeArchiveAt = lambdaTaskRoot
	optArchiveAt  = "/opt"

	// CodeDeliveryMount bind-mounts code from the host, CodeDeliveryCopy copies it into the container.
	CodeDeliveryMount = "mount"
	CodeDeliveryCopy  = "copy"
)

// deliversArchives reports whether the runtime has no host bind mounts and takes code as archives (Kubernetes).
func (b *InMemoryBackend) deliversArchives() bool {
	d, ok := b.docker.(container.ArchiveDeliverer)

	return ok && d.DeliversArchives()
}

// startArchiveContainer starts the function through a runtime that unpacks code and layers itself.
// Hot reload and EFS mounts need host paths and are refused; LAMBDA_DOCKER_FLAGS that name host paths or
// engine networks are dropped.
func (b *InMemoryBackend) startArchiveContainer(
	ctx context.Context,
	fn *FunctionConfiguration,
	env []string,
	srv *runtimeServer,
) (string, error) {
	if len(fn.FileSystemConfigs) > 0 {
		return "", fmt.Errorf(
			"%w: EFS file systems need host mounts, unavailable on this container runtime",
			ErrLambdaUnavailable,
		)
	}

	if b.isHotReloadFunction(fn) {
		return "", fmt.Errorf(
			"%w: hot reload needs host mounts, unavailable on this container runtime",
			ErrLambdaUnavailable,
		)
	}

	spec := container.Spec{
		Name:        fmt.Sprintf("gopherstack-lambda-%s-%s", fn.FunctionName, uuid.New().String()[:8]),
		Env:         env,
		MemoryBytes: int64(fn.MemorySize) * bytesPerMiB,
	}

	if err := b.fillCode(ctx, fn, &spec); err != nil {
		return "", err
	}

	var layerZips [][]byte

	for _, l := range b.collectLayerEntries(fn) {
		spec.Archives = append(spec.Archives, container.Archive{Dest: optArchiveAt, Zip: l.zipData})
		layerZips = append(layerZips, l.zipData)
	}

	extensions := effectiveExtensions(layerZips)

	if srv != nil && fn.PackageType == PackageTypeZip {
		srv.exts.setExternal(extensions)
	}

	if len(extensions) > 0 && fn.PackageType == PackageTypeZip {
		wrapWithInlineLauncher(&spec)
	}

	spec.Platform = platformForArchitectures(fn.Architectures)
	spec.OCIRuntime = b.ociRuntime
	b.noteMicroVM(ctx, fn)

	b.applyArchiveDockerFlags(ctx, &spec)

	if srv == nil || fn.PackageType == PackageTypeZip {
		return b.docker.CreateAndStart(ctx, spec)
	}

	srv.exts.holdInit()

	containerID, err := b.docker.CreateAndStart(ctx, spec)
	if err != nil {
		srv.exts.releaseInit()

		return containerID, err
	}

	b.startImageExtensions(ctx, srv, containerID)

	return containerID, nil
}

// fillCode sets the image and code archive for fn's package type.
func (b *InMemoryBackend) fillCode(ctx context.Context, fn *FunctionConfiguration, spec *container.Spec) error {
	if fn.PackageType != PackageTypeZip {
		spec.Image = fn.ImageURI

		return nil
	}

	baseImage := baseImageForRuntime(fn.Runtime)
	if baseImage == "" {
		return fmt.Errorf("%w: unsupported runtime %q", ErrLambdaUnavailable, fn.Runtime)
	}

	zipData, err := b.resolveZipData(ctx, fn)
	if err != nil {
		return err
	}

	spec.Image = baseImage
	spec.Archives = append(spec.Archives, container.Archive{Dest: codeArchiveAt, Zip: zipData})

	if strings.HasPrefix(fn.Runtime, "provided") {
		spec.Entrypoint = []string{"/var/task/bootstrap"}
	} else if fn.Handler != "" {
		spec.Cmd = []string{fn.Handler}
	}

	return nil
}

// copiesCode reports whether code and layers are copied into the function container instead of bind-mounted.
func (b *InMemoryBackend) copiesCode() bool {
	c, ok := b.docker.(container.ArchiveCopier)

	return ok && codeDeliveryCopies(b.settings.CodeDelivery, c.CopiesArchives(), container.InsideContainer())
}

// codeDeliveryCopies decides between copying and bind-mounting. A bind mount names a path the daemon must see,
// which a containerised gopherstack's own temp dir is not; auto therefore copies only when inside a container.
func codeDeliveryCopies(mode string, canCopy, insideContainer bool) bool {
	if !canCopy {
		return false
	}

	switch strings.ToLower(strings.TrimSpace(mode)) {
	case CodeDeliveryCopy:
		return true
	case CodeDeliveryMount:
		return false
	default:
		return insideContainer
	}
}

// zipDirectory packs dir into a zip, keeping modes and symlinks.
func zipDirectory(dir string) ([]byte, error) {
	var buf bytes.Buffer

	zw := zip.NewWriter(&buf)

	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}

		rel, relErr := filepath.Rel(dir, p)
		if relErr != nil || rel == "." {
			return relErr
		}

		return addDirEntry(zw, p, filepath.ToSlash(rel), d)
	})
	if err != nil {
		return nil, err
	}

	if err = zw.Close(); err != nil {
		return nil, fmt.Errorf("close zip: %w", err)
	}

	return buf.Bytes(), nil
}

func addDirEntry(zw *zip.Writer, p, rel string, d fs.DirEntry) error {
	info, err := d.Info()
	if err != nil {
		return err
	}

	hdr, err := zip.FileInfoHeader(info)
	if err != nil {
		return err
	}

	hdr.Name = rel
	hdr.Method = zip.Deflate

	if d.IsDir() {
		hdr.Name += "/"
	}

	w, err := zw.CreateHeader(hdr)
	if err != nil {
		return err
	}

	switch {
	case d.IsDir():
		return nil
	case info.Mode()&fs.ModeSymlink != 0:
		target, linkErr := os.Readlink(p)
		if linkErr != nil {
			return linkErr
		}

		_, err = io.WriteString(w, target)

		return err
	default:
		body, readErr := os.ReadFile(p) // #nosec G304 G122
		if readErr != nil {
			return readErr
		}

		_, err = w.Write(body)

		return err
	}
}
