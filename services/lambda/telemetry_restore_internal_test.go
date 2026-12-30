package lambda

import (
	"encoding/json/v2"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
)

func TestSnapStartRestoreEvents(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		metric    string
		want      []string
		absent    []string
		snapStart bool
	}{
		{
			name: "snapstart version", snapStart: true, metric: `"restoreDurationMs"`,
			want:   []string{"platform.restoreStart", "platform.restoreRuntimeDone", "platform.restoreReport"},
			absent: []string{"platform.initStart", "platform.initRuntimeDone", "platform.initReport"},
		},
		{
			name: "plain version", metric: `"initDurationMs"`,
			want:   []string{"platform.initStart", "platform.initRuntimeDone", "platform.initReport"},
			absent: []string{"platform.restoreStart", "platform.restoreRuntimeDone", "platform.restoreReport"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			h := newExtHarness(t)
			lis := newHTTPListener(t)
			h.srv.tel.ph.setIdentity(hubIdentity{functionName: "fn", version: "1", memoryMB: 128})
			h.srv.tel.ph.setSnapStart(tt.snapStart)
			h.srv.tel.initStart(time.Now())
			h.srv.exts.setExternal([]string{"tel-ext"})

			id := h.register(t, "tel-ext", "INVOKE")
			port := lis.addr[strings.LastIndex(lis.addr, ":")+1:]
			status, out := sub(t, h, apiTelemetry, id, `{"schemaVersion":"2022-07-01","types":["platform"],`+
				`"buffering":{"timeoutMs":25},"destination":{"protocol":"HTTP","URI":"http://sandbox.localdomain:`+port+`"}}`)
			require.Equal(t, http.StatusOK, status, out)

			firstNext := h.nextAsync(t, id)
			ctx := t.Context()
			done := make(chan struct{})

			go func() {
				defer close(done)

				_, _, _, _ = h.srv.invoke(ctx, []byte(`{}`), "", time.Minute)
			}()

			_, hdr, _, err := h.doRaw(ctx, http.MethodGet, "/2018-06-01/runtime/invocation/next", nil, "")
			require.NoError(t, err)

			reqID := hdr.Get("Lambda-Runtime-Aws-Request-Id")
			<-firstNext

			status, _, _ = h.do(t, http.MethodPost, "/2018-06-01/runtime/invocation/"+reqID+"/response", nil, `"ok"`)
			require.Equal(t, http.StatusAccepted, status)
			<-done

			_ = h.nextAsync(t, id)

			go func() {
				_, _, _, _ = h.doRaw(ctx, http.MethodGet, "/2018-06-01/runtime/invocation/next", nil, "")
			}()

			require.Eventually(t, func() bool {
				_, ok := lis.find("platform.report")

				return ok
			}, 10*time.Second, 10*time.Millisecond, "got %v", lis.types())

			types := lis.types()
			for _, w := range tt.want {
				assert.Contains(t, types, w)
			}

			for _, a := range tt.absent {
				assert.NotContains(t, types, a)
			}

			rep, _ := lis.find("platform.report")
			raw, _ := json.Marshal(rep.Record, jsonx.V1())
			assert.Contains(t, string(raw), tt.metric)
		})
	}
}
