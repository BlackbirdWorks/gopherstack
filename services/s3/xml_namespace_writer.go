package s3

import (
	"bytes"
	"net/http"
	"strings"
)

// xmlnsWriter adds the S3 default namespace to the root element of a successful
// XML response, as real S3 does; error documents carry none.
type xmlnsWriter struct {
	http.ResponseWriter
	status  int
	checked bool
}

func (w *xmlnsWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *xmlnsWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *xmlnsWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

func (w *xmlnsWriter) Write(p []byte) (int, error) {
	if w.checked {
		return w.ResponseWriter.Write(p)
	}

	w.checked = true

	if w.status != 0 && (w.status < http.StatusOK || w.status >= http.StatusMultipleChoices) {
		return w.ResponseWriter.Write(p)
	}

	if !strings.HasPrefix(w.Header().Get("Content-Type"), "application/xml") || w.Header().Get("Content-Length") != "" {
		return w.ResponseWriter.Write(p)
	}

	out, ok := addRootNamespace(p)
	if !ok {
		return w.ResponseWriter.Write(p)
	}

	if _, err := w.ResponseWriter.Write(out); err != nil {
		return 0, err
	}

	return len(p), nil
}

// addRootNamespace inserts xmlns after the root element name of body unless the root
// already declares a namespace, or is an Error or PostResponse document (neither is namespaced by S3).
func addRootNamespace(body []byte) ([]byte, bool) {
	i := 0

	for {
		j := bytes.IndexByte(body[i:], '<')
		if j < 0 {
			return nil, false
		}

		i += j
		if i+1 < len(body) && (body[i+1] == '?' || body[i+1] == '!') {
			end := bytes.IndexByte(body[i:], '>')
			if end < 0 {
				return nil, false
			}

			i += end

			continue
		}

		break
	}

	rest := body[i+1:]

	end := bytes.IndexAny(rest, " >/\r\n\t")
	if end <= 0 {
		return nil, false
	}

	name := string(rest[:end])
	if name == "Error" || name == "PostResponse" {
		return nil, false
	}

	tagEnd := bytes.IndexByte(rest, '>')
	if tagEnd < 0 || bytes.Contains(rest[:tagEnd], []byte("xmlns=")) {
		return nil, false
	}

	attr := []byte(` xmlns="` + xmlNamespaceS3 + `"`)
	pos := i + 1 + end
	out := make([]byte, 0, len(body)+len(attr))
	out = append(out, body[:pos]...)
	out = append(out, attr...)
	out = append(out, body[pos:]...)

	return out, true
}
