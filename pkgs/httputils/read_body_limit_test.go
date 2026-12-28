package httputils_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/httputils"
)

func TestReadBodyLimit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		size    int
		limit   int64
		tooLong bool
	}{
		{name: "empty", size: 0, limit: 8},
		{name: "under", size: 7, limit: 8},
		{name: "at limit", size: 8, limit: 8},
		{name: "over limit", size: 9, limit: 8, tooLong: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			payload := strings.Repeat("a", tc.size)
			req := httptest.NewRequest(http.MethodPost, "/", io.NopCloser(strings.NewReader(payload)))
			got, err := httputils.ReadBodyLimit(req, tc.limit)

			if tc.tooLong {
				var mbe *http.MaxBytesError
				require.ErrorAs(t, err, &mbe)
				assert.Equal(t, tc.limit, mbe.Limit)

				return
			}

			require.NoError(t, err)
			assert.Len(t, got, tc.size)
		})
	}

	t.Run("nil body", func(t *testing.T) {
		t.Parallel()

		req := httptest.NewRequest(http.MethodPost, "/", nil)
		req.Body = nil
		got, err := httputils.ReadBodyLimit(req, 4)
		require.NoError(t, err)
		assert.Nil(t, got)
	})
}

func TestReadBodyMax(t *testing.T) {
	t.Parallel()

	over := int(httputils.MaxRequestBodyBytes) + 1

	tests := []struct {
		name    string
		size    int
		limit   int64
		tooLong bool
	}{
		{name: "above default cap", size: over, limit: httputils.MaxRequestBodyBytes * 2},
		{name: "at raised limit", size: over, limit: int64(over)},
		{name: "over raised limit", size: over + 1, limit: int64(over), tooLong: true},
		{name: "default cap", size: over, limit: httputils.MaxRequestBodyBytes, tooLong: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(strings.Repeat("a", tc.size)))
			got, err := httputils.ReadBodyMax(req, tc.limit)

			if tc.tooLong {
				var mbe *http.MaxBytesError
				require.ErrorAs(t, err, &mbe)
				assert.Equal(t, tc.limit, mbe.Limit)

				return
			}

			require.NoError(t, err)
			assert.Len(t, got, tc.size)
		})
	}
}

func TestReadBodyMax_CachedBody(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		second  int64
		tooLong bool
	}{
		{name: "fits", second: 10},
		{name: "above", second: 100},
		{name: "below", second: 4, tooLong: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader("0123456789"))
			_, err := httputils.ReadBodyMax(req, httputils.MaxRequestBodyBytes)
			require.NoError(t, err)

			got, err := httputils.ReadBodyMax(req, tc.second)
			if tc.tooLong {
				var mbe *http.MaxBytesError
				require.ErrorAs(t, err, &mbe)
				assert.Equal(t, tc.second, mbe.Limit)

				return
			}

			require.NoError(t, err)
			assert.Len(t, got, 10)
		})
	}
}
