package client_test

import (
	"bufio"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/internal/dockercompat/client"
)

func hangingExecDaemon(t *testing.T, attached chan<- struct{}) *client.Client {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/exec"):
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"Id":"e1"}`))
		case strings.HasSuffix(r.URL.Path, "/start"):
			conn, rw, err := w.(http.Hijacker).Hijack()
			if err != nil {
				return
			}

			defer conn.Close()

			_, _ = rw.WriteString("HTTP/1.1 101 UPGRADED\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n")
			_ = rw.Flush()

			_, _ = rw.Write([]byte{1, 0, 0, 0, 0, 0, 0, 3, 'o', 'u', 't'})
			_ = rw.Flush()

			attached <- struct{}{}

			_, _ = io.Copy(io.Discard, bufio.NewReader(conn))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)

	c, err := client.NewClientWithOpts(client.WithHost("tcp://" + strings.TrimPrefix(srv.URL, "http://")))
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })

	return c
}

type signalWriter struct{ got chan struct{} }

func (w signalWriter) Write(p []byte) (int, error) {
	select {
	case w.got <- struct{}{}:
	default:
	}

	return len(p), nil
}

func TestContainerExecStream_CancelClosesAttachment(t *testing.T) {
	t.Parallel()

	attached := make(chan struct{}, 1)
	c := hangingExecDaemon(t, attached)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	frame := signalWriter{got: make(chan struct{}, 1)}

	go func() {
		_, err := c.ContainerExecStream(ctx, "cid", []string{"x"}, frame, io.Discard)
		done <- err
	}()

	select {
	case <-frame.got:
	case err := <-done:
		require.FailNow(t, "exec ended before producing output", "%v", err)
	}

	cancel()

	require.Error(t, <-done, "a cancelled exec stops reading instead of waiting for the process")
}
