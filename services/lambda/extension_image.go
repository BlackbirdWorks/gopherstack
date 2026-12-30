package lambda

import (
	"bytes"
	"context"
	"errors"
	"sort"
	"strings"

	"github.com/blackbirdworks/gopherstack/pkgs/container"
	"github.com/blackbirdworks/gopherstack/pkgs/logger"
)

const (
	extensionsMount          = "/opt/extensions"
	imageExtensionListScript = `for f in /opt/extensions/*; do
  if [ -f "$f" ] && [ -x "$f" ]; then echo "${f##*/}"; fi
done`
	imageExtensionStartScript = `exec </dev/null
(
` + extensionStartLoop + `) >>/proc/1/fd/1 2>&1 &
`
)

// startImageExtensions launches the executables found under /opt/extensions in a container-image
// function (image and layers merged), then tells the registry which names are external extensions.
// Images without /bin/sh are listed through the archive API and each extension is exec'd directly.
func (b *InMemoryBackend) startImageExtensions(ctx context.Context, srv *runtimeServer, containerID string) {
	res, err := b.docker.Exec(ctx, containerID, []string{shellPath, "-c", imageExtensionListScript})
	if err != nil || res.ExitCode != 0 {
		if b.startExtensionsWithoutShell(ctx, srv, containerID) {
			return
		}

		logger.Load(ctx).
			WarnContext(ctx, "lambda: cannot list /opt/extensions in the image; extensions are not started",
				"error", err, "exitCode", res.ExitCode)
		srv.exts.releaseInit()

		return
	}

	names := strings.Fields(res.Stdout)
	srv.exts.setExternal(names)

	if len(names) == 0 {
		return
	}

	start, startErr := b.docker.Exec(ctx, containerID, []string{shellPath, "-c", imageExtensionStartScript})
	if startErr != nil || start.ExitCode != 0 {
		logger.Load(ctx).WarnContext(ctx, "lambda: starting image extensions failed",
			"error", startErr, "exitCode", start.ExitCode, "stderr", start.Stderr)
	}
}

// startExtensionsWithoutShell lists /opt/extensions through the runtime and execs each executable directly,
// streaming its output into the telemetry hub. It reports false when the runtime cannot do either.
func (b *InMemoryBackend) startExtensionsWithoutShell(
	ctx context.Context, srv *runtimeServer, containerID string,
) bool {
	lister, listOK := b.docker.(container.DirLister)
	streamer, streamOK := b.docker.(container.StreamExecer)

	if !listOK || !streamOK {
		return false
	}

	entries, err := lister.ListDir(ctx, containerID, extensionsMount)
	if err != nil && !errors.Is(err, container.ErrPathNotFound) {
		return false
	}

	var names []string

	for _, e := range entries {
		if e.Executable() {
			names = append(names, e.Name)
		}
	}

	sort.Strings(names)
	srv.exts.setExternal(names)

	for _, name := range names {
		runCtx, cancel := srv.ownedContext(ctx)

		go func() {
			defer cancel()

			out := &extensionLines{split: lineSplitter{hub: srv.tel}}
			_, runErr := streamer.ExecStream(runCtx, containerID, []string{extensionsMount + "/" + name}, out)
			out.split.flush()

			if runErr != nil {
				logger.Load(runCtx).WarnContext(runCtx, "lambda: extension exited with an error",
					"extension", name, "error", runErr)
			}
		}()
	}

	return true
}

// extensionLines tags each line of an extension's output so it reaches the hub as an extension log.
type extensionLines struct {
	split lineSplitter
	mid   bool
}

func (w *extensionLines) Write(p []byte) (int, error) {
	n := len(p)

	for len(p) > 0 {
		if !w.mid {
			_, _ = w.split.Write([]byte(extensionLogMarker))
			w.mid = true
		}

		i := bytes.IndexByte(p, '\n')
		if i < 0 {
			_, _ = w.split.Write(p)

			break
		}

		_, _ = w.split.Write(p[:i+1])
		w.mid = false
		p = p[i+1:]
	}

	return n, nil
}
