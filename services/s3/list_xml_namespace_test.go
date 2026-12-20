package s3_test

import (
	"encoding/xml"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const s3XMLNS = "http://s3.amazonaws.com/doc/2006-03-01/"

func rootOf(t *testing.T, body string) xml.Name {
	t.Helper()

	dec := xml.NewDecoder(strings.NewReader(body))

	for {
		tok, err := dec.Token()
		require.NoError(t, err, body)

		if se, ok := tok.(xml.StartElement); ok {
			return se.Name
		}
	}
}

func TestListResponsesCarryNamespace(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		path string
		root string
	}{
		{name: "list v2", path: "/ns-bucket?list-type=2", root: "ListBucketResult"},
		{name: "list v1", path: "/ns-bucket", root: "ListBucketResult"},
		{name: "versions", path: "/ns-bucket?versions", root: "ListVersionsResult"},
		{name: "uploads", path: "/ns-bucket?uploads", root: "ListMultipartUploadsResult"},
		{name: "buckets", path: "/", root: "ListAllMyBucketsResult"},
		{name: "attributes", path: "/ns-bucket/a/b.yaml?attributes", root: "GetObjectAttributesResponse"},
		{name: "object tagging", path: "/ns-bucket/a/b.yaml?tagging", root: "Tagging"},
		{name: "versioning", path: "/ns-bucket?versioning", root: "VersioningConfiguration"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			handler, _ := newTestHandler(t)
			require.Equal(t, http.StatusOK, doRequest(handler, http.MethodPut, "/ns-bucket", nil, nil).Code)
			require.Equal(t, http.StatusOK,
				doRequest(handler, http.MethodPut, "/ns-bucket/a/b.yaml", strings.NewReader("x"), nil).Code)

			hdr := map[string]string{"X-Amz-Object-Attributes": "ETag"}
			rec := doRequest(handler, http.MethodGet, tt.path, nil, hdr)
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

			name := rootOf(t, rec.Body.String())
			assert.Equal(t, tt.root, name.Local)
			assert.Equal(t, s3XMLNS, name.Space)
		})
	}
}

func TestListEncodingTypeOnlyWhenRequested(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		path     string
		wantKey  string
		wantNote string
		wantEnc  bool
	}{
		{name: "v2 default", path: "/enc-bucket?list-type=2", wantKey: "<Key>a/b c.yaml</Key>"},
		{name: "v1 default", path: "/enc-bucket", wantKey: "<Key>a/b c.yaml</Key>"},
		{name: "versions default", path: "/enc-bucket?versions", wantKey: "<Key>a/b c.yaml</Key>"},
		{
			name:    "v2 url",
			path:    "/enc-bucket?list-type=2&encoding-type=url",
			wantKey: "<Key>a%2Fb+c.yaml</Key>",
			wantEnc: true,
		},
		{name: "v1 url", path: "/enc-bucket?encoding-type=url", wantKey: "<Key>a%2Fb+c.yaml</Key>", wantEnc: true},
		{
			name:    "versions url",
			path:    "/enc-bucket?versions&encoding-type=url",
			wantKey: "<Key>a%2Fb+c.yaml</Key>",
			wantEnc: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			handler, _ := newTestHandler(t)
			require.Equal(t, http.StatusOK, doRequest(handler, http.MethodPut, "/enc-bucket", nil, nil).Code)
			require.Equal(t, http.StatusOK,
				doRequest(handler, http.MethodPut, "/enc-bucket/a/b%20c.yaml", strings.NewReader("x"), nil).Code)

			rec := doRequest(handler, http.MethodGet, tt.path, nil, nil)
			require.Equal(t, http.StatusOK, rec.Code)

			body := rec.Body.String()
			assert.Contains(t, body, tt.wantKey)
			assert.Equal(t, tt.wantEnc, strings.Contains(body, "<EncodingType>url</EncodingType>"))
		})
	}
}

func TestXMLObjectBodiesAreNotRewritten(t *testing.T) {
	t.Parallel()

	const body = `<?xml version="1.0"?><Doc><Item>1</Item></Doc>`

	tests := []struct {
		name   string
		method string
		hdr    map[string]string
		want   string
	}{
		{name: "get", method: http.MethodGet, want: body},
		{name: "range", method: http.MethodGet, hdr: map[string]string{"Range": "bytes=0-9"}, want: body[:10]},
		{name: "head", method: http.MethodHead, want: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			handler, _ := newTestHandler(t)
			require.Equal(t, http.StatusOK, doRequest(handler, http.MethodPut, "/xml-bucket", nil, nil).Code)
			require.Equal(t, http.StatusOK, doRequest(handler, http.MethodPut, "/xml-bucket/doc.xml",
				strings.NewReader(body), map[string]string{"Content-Type": "application/xml"}).Code)

			rec := doRequest(handler, tt.method, "/xml-bucket/doc.xml", nil, tt.hdr)
			assert.Equal(t, tt.want, rec.Body.String())
			assert.NotContains(t, rec.Body.String(), "xmlns=")

			if tt.method == http.MethodGet {
				assert.Equal(t, strconv.Itoa(len(tt.want)), rec.Header().Get("Content-Length"))
			}
		})
	}
}

func TestListResponseContentLength(t *testing.T) {
	t.Parallel()

	handler, _ := newTestHandler(t)
	require.Equal(t, http.StatusOK, doRequest(handler, http.MethodPut, "/cl-bucket", nil, nil).Code)

	rec := doRequest(handler, http.MethodGet, "/cl-bucket?list-type=2", nil, nil)
	require.Equal(t, http.StatusOK, rec.Code)

	if cl := rec.Header().Get("Content-Length"); cl != "" {
		assert.Equal(t, strconv.Itoa(rec.Body.Len()), cl)
	}
}
