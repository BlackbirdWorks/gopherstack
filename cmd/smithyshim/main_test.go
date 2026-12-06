package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func pinnedSource(t *testing.T) []byte {
	t.Helper()

	dir, err := smithyDir()
	require.NoError(t, err)

	src, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(safeFileRel)))
	require.NoError(t, err)

	return src
}

const fixedSrc = `package io

import "io"

type safeWriteToReadCloser struct{}

func (r *safeWriteToReadCloser) WriteTo(w io.Writer) (int64, error) {
	if true {
		return 0, nil
	}
	return 0, nil
}
`

const unknownSrc = `package io

import "io"

type safeWriteToReadCloser struct{}

func (r *safeWriteToReadCloser) WriteTo(w io.Writer) (int64, error) {
	return 1, io.ErrClosedPipe
}
`

const wrongFuncSrc = `package io

import "io"

type other struct{}

func (r *other) WriteTo(w io.Writer) (int64, error) {
	return 0, io.EOF
}
`

func TestRewriteWriteTo(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		src     string
	}{
		{name: "fixed", src: fixedSrc, wantErr: errAlreadyFixed},
		{name: "unknown", src: unknownSrc, wantErr: errNotFound},
		{name: "wrong recv", src: wrongFuncSrc, wantErr: errNotFound},
		{name: "garbage", src: "not go", wantErr: io.ErrUnexpectedEOF},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := rewriteWriteTo([]byte(tt.src))
			require.Error(t, err)

			if !errors.Is(tt.wantErr, io.ErrUnexpectedEOF) {
				require.ErrorIs(t, err, tt.wantErr)
			}
		})
	}
}

// TestPinnedSmithyNeedsShim fails when upstream fixes WriteTo or reshapes it,
// either way the shim must be reviewed or deleted.
func TestPinnedSmithyNeedsShim(t *testing.T) {
	t.Parallel()

	src := pinnedSource(t)

	out, err := rewriteWriteTo(src)
	require.NoError(t, err)

	assert.NotEqual(t, src, out)
	assert.Equal(t, 1, bytes.Count(src, []byte("return 0, io.EOF"))-bytes.Count(out, []byte("return 0, io.EOF")))
	assert.Contains(t, string(out), "return 0, nil")
	assert.Equal(t, 1, strings.Count(string(out), "return 0, io.EOF"), "Read must keep io.EOF")

	again, err := rewriteWriteTo(src)
	require.NoError(t, err)
	assert.Equal(t, out, again)
}

// TestClosedBodyWriteTo drives the real smithy request body; it only passes
// with the shim (or a fixed upstream), so it is enforced when the task/CI
// wiring sets GOPHERSTACK_SMITHY_OVERLAY.
func TestClosedBodyWriteTo(t *testing.T) {
	t.Parallel()

	req, ok := smithyhttp.NewStackRequest().(*smithyhttp.Request)
	require.True(t, ok)

	req, err := req.SetStream(bytes.NewReader([]byte("payload")))
	require.NoError(t, err)

	body := req.Build(context.Background()).Body
	_, err = io.Copy(io.Discard, body)
	require.NoError(t, err)
	require.NoError(t, body.Close())

	_, err = io.Copy(io.Discard, body)
	if os.Getenv(envShimOn) == "" {
		t.Logf("shim not active; closed-body copy err = %v", err)

		return
	}

	require.NoError(t, err, "shim env set but smithy WriteTo still returns io.EOF")
}
