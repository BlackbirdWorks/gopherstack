package s3_test

import (
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/xmlappend"
	"github.com/blackbirdworks/gopherstack/services/s3"
)

func putControlKeyFixture(t *testing.T) *s3.S3Handler {
	t.Helper()

	handler, _ := newTestHandler(t)
	require.Equal(t, http.StatusOK, doRequest(handler, http.MethodPut, "/bkt", nil, nil).Code)

	ver := strings.NewReader(`<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`)
	require.Equal(t, http.StatusOK, doRequest(handler, http.MethodPut, "/bkt?versioning", ver, nil).Code)
	require.Equal(t, http.StatusOK,
		doRequest(handler, http.MethodPut, "/bkt/a%01b", strings.NewReader("x"), nil).Code)

	rec := doRequest(handler, http.MethodPost, "/bkt/a%01b?uploads", nil, nil)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	return handler
}

func TestXMLControlCharsAsReferences(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		method string
		path   string
		body   string
		want   []string
		status int
	}{
		{name: "list v2", path: "/bkt?list-type=2", want: []string{"<Key>a&#x1;b</Key>"}},
		{name: "list v2 url", path: "/bkt?list-type=2&encoding-type=url", want: []string{"<Key>a%01b</Key>"}},
		{name: "list v1", path: "/bkt", want: []string{"<Key>a&#x1;b</Key>"}},
		{name: "list v1 url", path: "/bkt?encoding-type=url", want: []string{"<Key>a%01b</Key>"}},
		{
			name: "list v2 params", path: "/bkt?list-type=2&prefix=a%01&delimiter=%01&start-after=a%02",
			want: []string{
				"<Prefix>a&#x1;</Prefix>", "<Delimiter>&#x1;</Delimiter>",
				"<StartAfter>a&#x2;</StartAfter>",
			},
		},
		{
			name: "list v1 params", path: "/bkt?prefix=a%01&delimiter=%01&marker=a%02",
			want: []string{
				"<Prefix>a&#x1;</Prefix>", "<Delimiter>&#x1;</Delimiter>",
				"<Marker>a&#x2;</Marker>",
			},
		},
		{name: "common prefix v2", path: "/bkt?list-type=2&delimiter=%01", want: []string{"<Prefix>a&#x1;</Prefix>"}},
		{name: "common prefix v1", path: "/bkt?delimiter=%01", want: []string{"<Prefix>a&#x1;</Prefix>"}},
		{
			name: "common prefix versions", path: "/bkt?versions&delimiter=%01",
			want: []string{"<Prefix>a&#x1;</Prefix>"},
		},
		{name: "common prefix uploads", path: "/bkt?uploads&delimiter=%01", want: []string{"<Prefix>a&#x1;</Prefix>"}},
		{
			name: "common prefix v2 url", path: "/bkt?list-type=2&delimiter=%01&encoding-type=url",
			want: []string{"<Prefix>a%01</Prefix>", "<Delimiter>%01</Delimiter>"},
		},
		{name: "versions", path: "/bkt?versions", want: []string{"<Key>a&#x1;b</Key>"}},
		{name: "versions url", path: "/bkt?versions&encoding-type=url", want: []string{"<Key>a%01b</Key>"}},
		{
			name: "versions params", path: "/bkt?versions&prefix=a%01&key-marker=a%02&delimiter=%01",
			want: []string{
				"<Prefix>a&#x1;</Prefix>", "<KeyMarker>a&#x2;</KeyMarker>",
				"<Delimiter>&#x1;</Delimiter>",
			},
		},
		{name: "uploads", path: "/bkt?uploads", want: []string{"<Key>a&#x1;b</Key>"}},
		{name: "uploads url", path: "/bkt?uploads&encoding-type=url", want: []string{"<Key>a%01b</Key>"}},
		{
			name: "uploads params", path: "/bkt?uploads&prefix=a%01&key-marker=a%02",
			want: []string{"<Prefix>a&#x1;</Prefix>", "<KeyMarker>a&#x2;</KeyMarker>"},
		},
		{name: "initiate", method: http.MethodPost, path: "/bkt/a%01b?uploads", want: []string{"<Key>a&#x1;b</Key>"}},
		{
			name: "delete objects", method: http.MethodPost, path: "/bkt?delete",
			body:   `<Delete><Object><Key>a&#x1;b</Key></Object></Delete>`,
			want:   []string{"<Deleted>", "<Key>a&#x1;b</Key>"},
			status: http.StatusOK,
		},
		{
			name: "delete objects hex", method: http.MethodPost, path: "/bkt?delete",
			body: `<Delete><Object><Key>a&#1;b</Key></Object><Object><Key>nope&#x2;</Key></Object></Delete>`,
			want: []string{"<Key>a&#x1;b</Key>", "<Key>nope&#x2;</Key>"},
		},
		{
			name: "no such version", path: "/bkt/a%01b?versionId=12345",
			want: []string{"<Key>a&#x1;b</Key>"}, status: http.StatusNotFound,
		},
		{
			name: "invalid version", path: "/bkt/a%01b?versionId=a%02",
			want: []string{"<ArgumentValue>a&#x2;</ArgumentValue>"}, status: http.StatusBadRequest,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			handler := putControlKeyFixture(t)

			method := tt.method
			if method == "" {
				method = http.MethodGet
			}

			var rdr io.Reader
			if tt.body != "" {
				rdr = strings.NewReader(tt.body)
			}

			rec := doRequest(handler, method, tt.path, rdr, nil)

			wantStatus := tt.status
			if wantStatus == 0 {
				wantStatus = http.StatusOK
			}

			require.Equal(t, wantStatus, rec.Code, rec.Body.String())

			for _, w := range tt.want {
				assert.Contains(t, rec.Body.String(), w)
			}

			assert.NotContains(t, rec.Body.String(), "�")
		})
	}
}

func TestXMLControlCharsDeleteRoundTrip(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		body string
	}{
		{name: "hex ref", body: `<Delete><Object><Key>a&#x1;b</Key></Object></Delete>`},
		{name: "decimal ref", body: `<Delete><Object><Key>a&#1;b</Key></Object></Delete>`},
		{
			name: "mixed",
			body: `<Delete><Object><Key>c&amp;d</Key></Object><Object><Key>a&#x1;b</Key></Object></Delete>`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			handler := putControlKeyFixture(t)

			rec := doRequest(handler, http.MethodPost, "/bkt?delete", strings.NewReader(tt.body), nil)
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			assert.Contains(t, rec.Body.String(), "<Key>a&#x1;b</Key>")
			assert.Equal(t, http.StatusNotFound, doRequest(handler, http.MethodHead, "/bkt/a%01b", nil, nil).Code)
		})
	}
}

func TestXMLControlCharsObjectRoundTrip(t *testing.T) {
	t.Parallel()

	tests := []struct {
		hdr    map[string]string
		name   string
		method string
		path   string
		want   int
	}{
		{name: "get", method: http.MethodGet, path: "/bkt/a%01b", want: http.StatusOK},
		{name: "head", method: http.MethodHead, path: "/bkt/a%01b", want: http.StatusOK},
		{
			name: "copy source", method: http.MethodPut, path: "/bkt/copy",
			hdr: map[string]string{"X-Amz-Copy-Source": "/bkt/a%01b"}, want: http.StatusOK,
		},
		{name: "delete", method: http.MethodDelete, path: "/bkt/a%01b", want: http.StatusNoContent},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			handler := putControlKeyFixture(t)

			rec := doRequest(handler, tt.method, tt.path, nil, tt.hdr)
			require.Equal(t, tt.want, rec.Code, rec.Body.String())
		})
	}
}

func TestKeyLikeResponseFieldsUseXMLText(t *testing.T) {
	t.Parallel()

	keyLike := map[string]bool{
		"Key": true, "Prefix": true, "Delimiter": true, "Marker": true, "NextMarker": true,
		"KeyMarker": true, "NextKeyMarker": true, "StartAfter": true, "Resource": true,
		"ArgumentValue": true, "Location": true,
	}

	types := []reflect.Type{
		reflect.TypeFor[s3.ListBucketResult](), reflect.TypeFor[s3.ListBucketV2Result](),
		reflect.TypeFor[s3.CommonPrefixXML](), reflect.TypeFor[s3.ObjectXML](),
		reflect.TypeFor[s3.ListVersionsResult](), reflect.TypeFor[s3.ObjectVersionXML](),
		reflect.TypeFor[s3.DeleteMarkerXML](), reflect.TypeFor[s3.InitiateMultipartUploadResult](),
		reflect.TypeFor[s3.CompleteMultipartUploadResult](), reflect.TypeFor[s3.DeletedXML](),
		reflect.TypeFor[s3.DeleteErrorXML](), reflect.TypeFor[s3.ErrorResponse](),
		reflect.TypeFor[s3.InvalidRangeError](), reflect.TypeFor[s3.ListMultipartUploadsResult](),
		reflect.TypeFor[s3.MultipartUpload](), reflect.TypeFor[s3.ListPartsResult](),
	}

	for _, typ := range types {
		t.Run(strings.ToLower(typ.Name()), func(t *testing.T) {
			t.Parallel()

			for f := range typ.Fields() {
				if keyLike[f.Name] {
					assert.Equal(t, reflect.TypeFor[xmlappend.Text](), f.Type, f.Name)
				}
			}
		})
	}
}
