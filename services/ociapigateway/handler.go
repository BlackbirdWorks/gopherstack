package ociapigateway

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/labstack/echo/v5"

	"github.com/blackbirdworks/gopherstack/pkgs/httputils"
	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
	"github.com/blackbirdworks/gopherstack/pkgs/lockmetrics"
	"github.com/blackbirdworks/gopherstack/pkgs/logger"
	"github.com/blackbirdworks/gopherstack/pkgs/ociauth"
	"github.com/blackbirdworks/gopherstack/pkgs/portalloc"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	"github.com/blackbirdworks/gopherstack/pkgs/telemetry"
)

const (
	maxBodyBytes      = 1 << 20
	readHeaderTimeout = 10 * time.Second
	readTimeout       = time.Minute
	idleTimeout       = 120 * time.Second
	sweepInterval     = time.Minute
	adminBodyLimit    = 1 << 20
)

// req is the per-request state handed to every operation.
type req struct {
	w    http.ResponseWriter
	r    *http.Request
	rt   route
	body []byte
}

type opFunc func(h *Handler, q *req) error

// Handler serves OCI API Gateway: gateways, deployments, certificates, work requests and the deployed-API data plane.
type Handler struct {
	Backend     *InMemoryBackend
	srvMu       *lockmetrics.RWMutex
	srv         *http.Server
	tlsSrv      *http.Server
	stop        chan struct{}
	ops         map[string]opFunc
	wg          sync.WaitGroup
	Port        int
	TLSPort     int // negative binds an ephemeral port, stored back here
	EnforceAuth bool
}

var (
	_ service.BackgroundWorker = (*Handler)(nil)
	_ service.Shutdowner       = (*Handler)(nil)
	_ service.Resettable       = (*Handler)(nil)
)

// NewHandler creates a Handler; callers override Port and EnforceAuth from Settings.
func NewHandler(backend *InMemoryBackend) *Handler {
	return &Handler{
		Backend: backend, Port: DefaultPort, ops: buildOps(),
		srvMu: lockmetrics.New("ociapigateway.server"),
	}
}

// Name returns the service name.
func (h *Handler) Name() string { return "OCIAPIGateway" }

// GetSupportedOperations lists the supported operations.
func (h *Handler) GetSupportedOperations() []string {
	ops := make([]string, 0, len(h.ops))
	for k := range h.ops {
		ops = append(ops, k)
	}

	return ops
}

// RouteMatcher never matches: OCIAPIGateway runs on its own listener.
func (h *Handler) RouteMatcher() service.Matcher {
	return func(*echo.Context) bool { return false }
}

// MatchPriority is irrelevant because RouteMatcher never matches.
func (h *Handler) MatchPriority() int { return 0 }

// ExtractOperation returns the operation name for metrics.
func (h *Handler) ExtractOperation(c *echo.Context) string { return parseRoute(c.Request()).op }

// ExtractResource returns the addressed resource id for metrics.
func (h *Handler) ExtractResource(c *echo.Context) string {
	p := parseRoute(c.Request()).params
	for _, k := range []string{
		keyGatewayID, keyDeploymentID, "certificateId", "workRequestId", "apiId", "sdkId", "usagePlanId", "subscriberId",
	} {
		if v := p[k]; v != "" {
			return v
		}
	}

	return ""
}

// Reset clears all in-memory state.
func (h *Handler) Reset() { h.Backend.Reset() }

type errorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (q *req) header(k, v string) { q.w.Header().Set(k, v) }

func (q *req) json(status int, v any, etag string) error {
	out, err := json.Marshal(v, jsonx.V1())
	if err != nil {
		return fmt.Errorf("ociapigateway: encode response: %w", err)
	}

	if etag != "" {
		q.header("etag", etag)
	}

	httputils.WriteJSONBytes(q.w, status, out)

	return nil
}

func (q *req) query(k string) string { return q.r.URL.Query().Get(k) }

func (q *req) param(k string) string { return q.rt.params[k] }

func (q *req) ifMatch() string { return q.r.Header.Get("If-Match") }

func (q *req) listOpts() ListOpts {
	n, _ := strconv.Atoi(q.query("limit"))

	return ListOpts{SortBy: q.query("sortBy"), Order: q.query("sortOrder"), Page: q.query("page"), Limit: n}
}

func (q *req) accepted(workRequestID string) error {
	q.header("opc-work-request-id", workRequestID)
	q.w.WriteHeader(http.StatusAccepted)

	return nil
}

func (q *req) nextPage(next string) {
	if next != "" {
		q.header("opc-next-page", next)
	}
}

func (q *req) decode(v any) error {
	if len(q.body) == 0 {
		return errMissing("A request body is required")
	}

	dec := jsontext.NewDecoder(bytes.NewReader(q.body))

	if err := json.UnmarshalDecode(dec, v, jsonx.V1(), jsonx.UseNumber()); err != nil {
		return newErr(
			http.StatusBadRequest,
			"CannotParseRequest",
			"The request body is not valid JSON for this operation",
		)
	}

	return nil
}

func (h *Handler) fail(q *req, err error) {
	var ae *APIError
	if !errors.As(err, &ae) {
		logger.Load(q.r.Context()).ErrorContext(q.r.Context(), "ociapigateway: internal error", "error", err)

		ae = newErr(http.StatusInternalServerError, "InternalServerError", "An unexpected error occurred")
	}

	q.header("Content-Type", "application/json")
	q.w.WriteHeader(ae.Status)

	out, _ := json.Marshal(
		errorBody{Code: ae.Code, Message: ae.Message},
		jsonx.V1(),
	) //nolint:errchkjson // static shape
	_, _ = q.w.Write(out)
}

// Handler returns the Echo handler for all OCIAPIGateway requests.
func (h *Handler) Handler() echo.HandlerFunc { return h.handle(true) }

// Trusted returns a handler that skips request-signature verification, for the in-process dashboard proxy.
func (h *Handler) Trusted() echo.HandlerFunc { return h.handle(false) }

func (h *Handler) handle(verify bool) echo.HandlerFunc {
	return func(c *echo.Context) error {
		q := &req{w: c.Response(), r: c.Request(), rt: parseRoute(c.Request())}
		q.header("opc-request-id", strings.ToUpper(uuid.NewString()))

		if q.rt.op == opAdminKeys {
			if strings.HasSuffix(q.r.URL.Path, "/ca-bundles") {
				h.adminCABundles(q)
			} else {
				h.adminKeys(q)
			}

			return nil
		}

		h.Backend.Sweep()

		if q.rt.op == opDataPlane {
			h.Backend.ServeData(q.w, q.r)

			return nil
		}

		if err := h.serve(q, verify); err != nil {
			h.fail(q, err)
		}

		return nil
	}
}

func (h *Handler) serve(q *req, verify bool) error {
	fn, ok := h.ops[q.rt.op]
	if !ok {
		return errNoRoute()
	}

	body, err := io.ReadAll(http.MaxBytesReader(q.w, q.r.Body, maxBodyBytes))
	if err != nil {
		return newErr(http.StatusRequestEntityTooLarge, "PayloadTooLarge", "Request body is too large or unreadable")
	}

	q.body = body

	if verify {
		if _, err = ociauth.Verify(q.r, q.body, ociauth.Options{
			Registry: h.Backend.Auth, Now: h.Backend.nowUTC, Enforce: h.EnforceAuth,
		}); err != nil {
			return errAuth("The required information to complete authentication was not provided or was incorrect.")
		}
	}

	return fn(h, q)
}

type adminKeyReq struct {
	Tenancy   string `json:"tenancy"`
	User      string `json:"user"`
	PublicKey string `json:"publicKey"`
}

// adminKeys is the emulator-only control endpoint (/_gopherstack/oci/keys) for registering API
// public keys; once registered, requests signed with that keyId are cryptographically verified.
func (h *Handler) adminKeys(q *req) {
	switch q.r.Method {
	case http.MethodPost:
		var in adminKeyReq

		body, _ := io.ReadAll(io.LimitReader(q.r.Body, adminBodyLimit))
		if err := json.Unmarshal(body, &in, jsonx.V1()); err != nil || in.Tenancy == "" || in.User == "" {
			h.fail(q, errParam("tenancy, user and publicKey are required"))

			return
		}

		fp, err := h.Backend.Auth.Register(in.Tenancy, in.User, in.PublicKey)
		if err != nil {
			h.fail(q, errParam(err.Error()))

			return
		}

		_ = q.json(http.StatusCreated, map[string]string{
			"keyId": ociauth.KeyID{Tenancy: in.Tenancy, User: in.User, Fingerprint: fp}.String(), "fingerprint": fp,
		}, "")
	case http.MethodGet:
		_ = q.json(http.StatusOK, h.Backend.Auth.Records(), "")
	case http.MethodDelete:
		if !h.Backend.Auth.Remove(q.r.URL.Query().Get("keyId")) {
			h.fail(q, newErr(http.StatusNotFound, "NotFound", "No such API key"))

			return
		}

		q.w.WriteHeader(http.StatusNoContent)
	default:
		h.fail(q, errNoRoute())
	}
}

// StartWorker binds the dedicated listener synchronously so a port conflict is returned to the caller.
func (h *Handler) StartWorker(ctx context.Context) error {
	listener, port, err := portalloc.ListenTCP(ctx, h.Port)
	if err != nil {
		return fmt.Errorf("ociapigateway: bind port %d: %w", h.Port, err)
	}

	h.Port = port

	var extra net.Listener

	if h.TLSPort != 0 {
		var tlsBound int

		if extra, tlsBound, err = portalloc.ListenTCP(ctx, max(h.TLSPort, 0)); err != nil {
			_ = listener.Close()

			return fmt.Errorf("ociapigateway: bind TLS port %d: %w", h.TLSPort, err)
		}

		h.TLSPort = tlsBound
	}

	e := echo.New()
	e.Use(logger.EchoMiddleware(logger.Load(ctx)))
	e.Any("/*", telemetry.WrapEchoHandler("OCIAPIGateway", h.Handler(), h))

	srv := &http.Server{
		Handler: e, ReadHeaderTimeout: readHeaderTimeout, ReadTimeout: readTimeout, IdleTimeout: idleTimeout,
	}
	tlsSrv := &http.Server{
		Handler: e, ReadHeaderTimeout: readHeaderTimeout, ReadTimeout: readTimeout, IdleTimeout: idleTimeout,
	}
	stop := make(chan struct{})

	h.srvMu.Lock("StartWorker")
	h.srv, h.tlsSrv, h.stop = srv, tlsSrv, stop
	h.srvMu.Unlock()

	plainLn, secureLn := splitListener(listener, &h.wg)
	tlsCfg := &tls.Config{GetConfigForClient: h.Backend.tlsConfigFor, MinVersion: tls.VersionTLS12}
	tlsLn := tls.NewListener(secureLn, tlsCfg)

	workerCtx := logger.WithWorker(ctx, "ociapigateway", "listener")

	logger.Load(workerCtx).InfoContext(workerCtx, "ociapigateway: starting dedicated listener", "port", h.Port)

	h.serveOn(workerCtx, srv, plainLn, "listener stopped")
	h.serveOn(workerCtx, tlsSrv, tlsLn, "TLS listener stopped")

	if extra != nil {
		h.serveOn(workerCtx, tlsSrv, tls.NewListener(extra, tlsCfg), "TLS port listener stopped")
	}

	h.wg.Go(func() {
		t := time.NewTicker(sweepInterval)
		defer t.Stop()

		for {
			select {
			case <-t.C:
				h.Backend.Sweep()
			case <-stop:
				return
			case <-ctx.Done():
				return
			}
		}
	})

	return nil
}

func (h *Handler) serveOn(ctx context.Context, srv *http.Server, ln net.Listener, stopped string) {
	log := logger.Load(ctx)

	h.wg.Go(func() {
		err := srv.Serve(ln)
		if err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
			log.ErrorContext(ctx, "ociapigateway: "+stopped, "error", err)
		}
	})
}

// Shutdown stops the listener and the sweeper.
func (h *Handler) Shutdown(ctx context.Context) {
	h.srvMu.Lock("Shutdown")
	srv, tlsSrv, stop := h.srv, h.tlsSrv, h.stop
	h.srv, h.tlsSrv, h.stop = nil, nil, nil
	h.srvMu.Unlock()

	if srv == nil {
		return
	}

	close(stop)

	log := logger.Load(ctx)

	for _, s := range []*http.Server{srv, tlsSrv} {
		if err := s.Shutdown(ctx); err != nil {
			log.ErrorContext(ctx, "ociapigateway: graceful shutdown failed, forcing close", "error", err)

			if closeErr := s.Close(); closeErr != nil {
				log.ErrorContext(ctx, "ociapigateway: forced close also failed", "error", closeErr)
			}
		}
	}

	h.wg.Wait()
}
