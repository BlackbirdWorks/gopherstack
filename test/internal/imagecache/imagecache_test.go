package imagecache_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"

	"github.com/blackbirdworks/gopherstack/test/internal/imagecache"
)

func writeInputs(t *testing.T, bin, dockerfile string) (string, string) {
	t.Helper()

	dir := t.TempDir()
	b := filepath.Join(dir, "bin")
	d := filepath.Join(dir, "Dockerfile.test")
	require.NoError(t, os.WriteFile(b, []byte(bin), 0o600))
	require.NoError(t, os.WriteFile(d, []byte(dockerfile), 0o600))

	return b, d
}

func TestHash(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		binA, dfA  string
		binB, dfB  string
		wantEquals bool
	}{
		{name: "identical", binA: "x", dfA: "d", binB: "x", dfB: "d", wantEquals: true},
		{name: "binary changed", binA: "x", dfA: "d", binB: "y", dfB: "d"},
		{name: "dockerfile changed", binA: "x", dfA: "d", binB: "x", dfB: "e"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ba, da := writeInputs(t, tt.binA, tt.dfA)
			bb, db := writeInputs(t, tt.binB, tt.dfB)
			ha, err := imagecache.Hash(ba, da)
			require.NoError(t, err)
			hb, err := imagecache.Hash(bb, db)
			require.NoError(t, err)
			assert.Equal(t, tt.wantEquals, ha == hb)
		})
	}

	t.Run("missing binary", func(t *testing.T) {
		t.Parallel()

		_, d := writeInputs(t, "x", "d")
		_, err := imagecache.Hash(filepath.Join(t.TempDir(), "nope"), d)
		require.Error(t, err)
	})
}

func TestHashFileMode(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		modeA      os.FileMode
		modeB      os.FileMode
		wantEquals bool
	}{
		{name: "same mode", modeA: 0o700, modeB: 0o700, wantEquals: true},
		{name: "mode changed", modeA: 0o700, modeB: 0o755},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ba, da := writeInputs(t, "x", "d")
			bb, db := writeInputs(t, "x", "d")
			require.NoError(t, os.Chmod(ba, tt.modeA))
			require.NoError(t, os.Chmod(bb, tt.modeB))
			ha, err := imagecache.Hash(ba, da)
			require.NoError(t, err)
			hb, err := imagecache.Hash(bb, db)
			require.NoError(t, err)
			assert.Equal(t, tt.wantEquals, ha == hb)
		})
	}
}

func TestApply(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		wantImage  string
		wantTagged string
		exists     bool
		wantBuild  bool
		wantKeep   bool
	}{
		{name: "reuse", exists: true, wantImage: "gopherstack-test:abc"},
		{name: "build", exists: false, wantBuild: true, wantKeep: true, wantTagged: "abc"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var req testcontainers.ContainerRequest
			req.Context = "../.."
			req.Dockerfile = "Dockerfile.test"
			imagecache.Apply(&req, "abc", tt.exists)
			assert.Equal(t, tt.wantImage, req.Image)
			assert.Equal(t, tt.wantBuild, req.Dockerfile != "")
			assert.Equal(t, tt.wantKeep, req.KeepImage)
			assert.Equal(t, tt.wantTagged, req.Tag)
		})
	}
}
