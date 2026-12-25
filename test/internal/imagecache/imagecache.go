// Package imagecache lets container-backed test suites reuse a Docker image
// built from an identical bin/gopherstack-linux instead of rebuilding it.
package imagecache

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// Repo is the local repository name for reusable test images.
const Repo = "gopherstack-test"

const hashLen = 16

// Hash digests the binary and the Dockerfile; any change yields a new tag.
func Hash(binPath, dockerfilePath string) (string, error) {
	h := sha256.New()

	for _, p := range []string{dockerfilePath, binPath} {
		f, err := os.Open(p)
		if err != nil {
			return "", fmt.Errorf("imagecache: open %s: %w", p, err)
		}

		_, copyErr := io.Copy(h, f)
		_ = f.Close()

		if copyErr != nil {
			return "", fmt.Errorf("imagecache: hash %s: %w", p, copyErr)
		}
	}

	return hex.EncodeToString(h.Sum(nil))[:hashLen], nil
}

// Ref returns the image reference for a content hash.
func Ref(hash string) string { return Repo + ":" + hash }

// Apply points req at the cached image when it exists, else tags the build so
// the next run can reuse it.
func Apply(req *testcontainers.ContainerRequest, hash string, exists bool) {
	ref := Ref(hash)

	if exists {
		req.FromDockerfile = testcontainers.FromDockerfile{}
		req.Image = ref

		return
	}

	req.FromDockerfile.Repo = Repo
	req.FromDockerfile.Tag = hash
	req.FromDockerfile.KeepImage = true
}

// Prepare hashes the inputs, checks the local Docker daemon for the image and
// configures req accordingly. It reports whether the image was reused.
func Prepare(
	ctx context.Context, req *testcontainers.ContainerRequest, binPath, dockerfilePath string,
) (bool, error) {
	hash, err := Hash(binPath, dockerfilePath)
	if err != nil {
		return false, err
	}

	cli, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return false, fmt.Errorf("imagecache: docker client: %w", err)
	}

	defer func() { _ = cli.Close() }()

	_, err = cli.ImageInspect(ctx, Ref(hash))
	exists := err == nil
	Apply(req, hash, exists)

	if !exists {
		pruneStale(ctx, cli, hash)
	}

	return exists, nil
}

// pruneStale drops older tags of Repo; images in use refuse removal and stay.
func pruneStale(ctx context.Context, cli *testcontainers.DockerClient, keepHash string) {
	imgs, err := cli.ImageList(ctx, client.ImageListOptions{Filters: client.Filters{}.Add("reference", Repo)})
	if err != nil {
		return
	}

	for _, img := range imgs.Items {
		for _, tag := range img.RepoTags {
			if tag != Ref(keepHash) && strings.HasPrefix(tag, Repo+":") {
				_, _ = cli.ImageRemove(ctx, tag, client.ImageRemoveOptions{})
			}
		}
	}
}
