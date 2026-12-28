package lambda

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/blackbirdworks/gopherstack/pkgs/arn"
	"github.com/blackbirdworks/gopherstack/pkgs/config"
	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
	"github.com/blackbirdworks/gopherstack/pkgs/logger"
)

// ErrInvocationTimeout is returned when a Lambda invocation exceeds its deadline.
var ErrInvocationTimeout = errors.New("lambda invocation timed out")

// pendingInvocation represents an in-flight Lambda invocation waiting for a container response.
type pendingInvocation struct {
	deadline      time.Time
	createdAt     time.Time // when the event was first received (used for MaximumEventAgeInSeconds)
	requestID     string
	clientContext string
	// durableExecARN is set for an async (Event) invocation of a durable function so
	// the retry loop can record the execution's completion once retries are exhausted.
	durableExecARN string
	// qualifier is the version/alias the caller invoked ("" for the bare function);
	// executedVersion is the version it resolved to.
	qualifier       string
	executedVersion string
	result          chan invocationResult
	payload         []byte
	sealInline      bool
}

// invocationResult holds the outcome of a Lambda container invocation.
type invocationResult struct {
	headers    http.Header
	payload    []byte
	statusCode int
	isError    bool
}

// runtimeServer is a per-function Lambda Runtime API server.
// Containers call /next to receive invocations and /response or /error to return results.
type runtimeServer struct {
	srv            *http.Server
	queue          chan *pendingInvocation
	done           chan struct{}
	exts           *extensionRegistry
	tel            *telemetryHub
	logs           *logRecorder
	logCancel      atomic.Pointer[context.CancelFunc]
	shutdownReason atomic.Pointer[string]
	closing        chan struct{}
	exited         chan struct{}
	exitCancel     atomic.Pointer[context.CancelFunc]
	exitErr        error
	pending        sync.Map
	port           int
	exitCode       atomic.Int64
	stopOnce       sync.Once
	logOnce        sync.Once
	exitOnce       sync.Once
	traceActive    atomic.Bool
}

// runtimeQueueSize is the buffered depth of the invocation queue per function.
const runtimeQueueSize = 10

// invocationPathParts is the expected number of path segments after stripping the prefix.
const invocationPathParts = 2

// runtimeReadHeaderTimeout limits time to read request headers, guarding against Slowloris.
const runtimeReadHeaderTimeout = 10 * time.Second

// containerResponseGracePeriod is the brief window to wait for a container response
// that arrived concurrently with a timeout or context cancellation.
const containerResponseGracePeriod = 100 * time.Millisecond

// maxInvocationResponseBytes caps the body size for runtime POSTs from a container
// (invocation/response, invocation/error, init/error). AWS Lambda's documented
// synchronous response limit is 6 MiB; anything larger is rejected.
const maxInvocationResponseBytes = 6 * 1024 * 1024

// newRuntimeServer creates a runtimeServer for the given port. Call start() to begin listening.
func newRuntimeServer(port int) *runtimeServer {
	s := &runtimeServer{
		port:  port,
		queue: make(chan *pendingInvocation, runtimeQueueSize),
		done:  make(chan struct{}),

		exts:    newExtensionRegistry(),
		tel:     newTelemetryHub(),
		logs:    newLogRecorder(),
		closing: make(chan struct{}),
		exited:  make(chan struct{}),
	}
	s.exts.hub = s.tel

	return s
}

// setShutdownReason sets the reason carried by the SHUTDOWN event extensions receive.
func (s *runtimeServer) setShutdownReason(reason string) { s.shutdownReason.Store(&reason) }

// routes returns the Runtime API and Extensions API handler.
func (s *runtimeServer) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/2018-06-01/runtime/invocation/next", s.handleNext)
	mux.HandleFunc("/2018-06-01/runtime/invocation/", s.handleInvocationResult)
	mux.HandleFunc("/2018-06-01/runtime/init/error", s.handleInitError)
	mux.HandleFunc(extensionPathPrefix+"register", s.handleExtensionRegister)
	mux.HandleFunc(extensionPathPrefix+"event/next", s.handleExtensionNext)
	mux.HandleFunc(extensionPathPrefix+"init/error", s.handleExtensionError(true))
	mux.HandleFunc(extensionPathPrefix+"exit/error", s.handleExtensionError(false))
	mux.HandleFunc(telemetryPath, s.handleSubscribe(apiTelemetry))
	mux.HandleFunc(logsPath, s.handleSubscribe(apiLogs))

	return mux
}

// start begins listening on the configured port and serves the Runtime API.
func (s *runtimeServer) start(ctx context.Context) error {
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", fmt.Sprintf(":%d", s.port))
	if err != nil {
		return fmt.Errorf("runtime server listen on :%d: %w", s.port, err)
	}

	return s.serve(ctx, ln)
}

// serve runs the Runtime API on an already-bound ln.
func (s *runtimeServer) serve(ctx context.Context, ln net.Listener) error {
	s.srv = &http.Server{
		Addr:              fmt.Sprintf(":%d", s.port),
		Handler:           s.routes(),
		ReadHeaderTimeout: runtimeReadHeaderTimeout,
	}

	log := logger.Load(ctx)

	go func() {
		defer close(s.done)

		if serveErr := s.srv.Serve(ln); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			log.ErrorContext(ctx, "lambda runtime server error", "port", s.port, "error", serveErr)
		}
	}()

	return nil
}

// stop shuts down the runtime server gracefully.
func (s *runtimeServer) stop(ctx context.Context) {
	reason := shutdownReasonSpindown
	if r := s.shutdownReason.Load(); r != nil {
		reason = *r
	}

	s.tel.invokePhaseEnded(ctx, time.Now())
	s.tel.flush(ctx)
	s.exts.shutdown(ctx, reason)
	s.tel.close(ctx)

	if cancel := s.logCancel.Load(); cancel != nil {
		(*cancel)()
	}

	s.logs.stop()

	if cancel := s.exitCancel.Load(); cancel != nil {
		(*cancel)()
	}

	s.stopOnce.Do(func() {
		close(s.closing)
		s.exts.close()
	})

	if s.srv != nil {
		_ = s.srv.Shutdown(ctx)

		select {
		case <-s.done:
		case <-ctx.Done():
		}
	}
}

// invoke enqueues a payload and blocks until the container responds or timeout is reached.
// Returns the response payload, whether it was a function error, and any system error.
func (s *runtimeServer) invoke(
	ctx context.Context,
	payload []byte,
	clientContext string,
	timeout time.Duration,
) ([]byte, bool, string, error) {
	return s.invokeSealing(ctx, payload, clientContext, timeout, true)
}

// invokeSealing is invoke; sealInline false lets the invocation log be sealed after the response is delivered.
func (s *runtimeServer) invokeSealing(
	ctx context.Context,
	payload []byte,
	clientContext string,
	timeout time.Duration,
	sealInline bool,
) ([]byte, bool, string, error) {
	reqID := uuid.New().String()
	inv := &pendingInvocation{
		sealInline:    sealInline,
		requestID:     reqID,
		payload:       payload,
		clientContext: clientContext,
		deadline:      time.Now().Add(timeout),
		result:        make(chan invocationResult, 1),
	}

	select {
	case s.queue <- inv:
	case <-s.exited:
		return s.exitResult(ctx, reqID)
	case <-ctx.Done():
		return nil, false, "", ctx.Err()
	}

	return s.awaitResult(ctx, inv, reqID, timeout)
}

// awaitResult waits for inv's outcome. A result the container already produced wins over its later exit.
func (s *runtimeServer) awaitResult(
	ctx context.Context,
	inv *pendingInvocation,
	reqID string,
	timeout time.Duration,
) ([]byte, bool, string, error) {
	timeoutTimer := time.NewTimer(timeout)
	defer timeoutTimer.Stop()

	select {
	case res := <-inv.result:
		return res.payload, res.isError, reqID, nil
	case <-timeoutTimer.C:
		if res, ok, _ := s.lateResult(inv); ok {
			return res.payload, res.isError, reqID, nil
		}

		s.tel.timedOut(ctx, reqID, time.Now())
		s.logs.finish(ctx, reqID, false,
			fmt.Sprintf("RequestId: %s Error: Task timed out after %.2f seconds", reqID, timeout.Seconds()))

		return nil, false, "", fmt.Errorf("%w after %s", ErrInvocationTimeout, timeout)
	case <-s.exited:
		select {
		case res := <-inv.result:
			return res.payload, res.isError, reqID, nil
		default:
		}

		s.pending.Delete(inv.requestID)

		return s.exitResult(ctx, reqID)
	case <-ctx.Done():
		res, ok, removed := s.lateResult(inv)
		if ok {
			return res.payload, res.isError, reqID, nil
		}

		if removed {
			s.logs.finish(context.WithoutCancel(ctx), reqID, false)
		}

		return nil, false, "", ctx.Err()
	}
}

// lateResult removes inv from pending, reporting removed. If the handler already claimed it, it waits for the
// result, allowing for the log settling the handler does before delivering it.
func (s *runtimeServer) lateResult(inv *pendingInvocation) (invocationResult, bool, bool) {
	if _, removed := s.pending.LoadAndDelete(inv.requestID); removed {
		return invocationResult{}, false, true
	}

	graceTimer := time.NewTimer(containerResponseGracePeriod + logSettleMax)
	defer graceTimer.Stop()

	select {
	case res := <-inv.result:
		return res, true, false
	case <-graceTimer.C:
		return invocationResult{}, false, false
	}
}

// markExited records that the function's container stopped, failing in-flight and later invocations at once.
func (s *runtimeServer) markExited(code int) { s.markExitedErr(code, nil) }

// markExitedErr is markExited with a system error that replaces the Runtime.ExitError payload.
func (s *runtimeServer) markExitedErr(code int, err error) {
	s.exitOnce.Do(func() {
		s.exitCode.Store(int64(code))
		s.exitErr = err
		close(s.exited)
	})
}

// exitResult is the outcome of an invocation whose runtime exited.
func (s *runtimeServer) exitResult(ctx context.Context, reqID string) ([]byte, bool, string, error) {
	s.finishExited(ctx, reqID)

	if s.exitErr != nil {
		return nil, false, "", s.exitErr
	}

	return s.exitPayload(reqID), true, reqID, nil
}

func (s *runtimeServer) finishExited(ctx context.Context, reqID string) {
	s.logs.finish(ctx, reqID, true,
		fmt.Sprintf("RequestId: %s Error: Runtime exited with error: exit status %d", reqID, s.exitCode.Load()),
		"Runtime.ExitError")
}

// finishUnanswered ends the log of an invocation the runtime never answered: it exited, or timed out.
func (s *runtimeServer) finishUnanswered(ctx context.Context, reqID string, timeout time.Duration) {
	if s.hasExited() {
		s.finishExited(ctx, reqID)

		return
	}

	s.logs.finish(ctx, reqID, false,
		fmt.Sprintf("RequestId: %s Error: Task timed out after %.2f seconds", reqID, timeout.Seconds()))
}

func (s *runtimeServer) hasExited() bool {
	select {
	case <-s.exited:
		return true
	default:
		return false
	}
}

// exitPayload is the error Lambda reports when the runtime process dies: errorType Runtime.ExitError.
func (s *runtimeServer) exitPayload(reqID string) []byte {
	body, _ := json.Marshal(struct {
		ErrorType    string `json:"errorType"`
		ErrorMessage string `json:"errorMessage"`
	}{
		ErrorType: "Runtime.ExitError",
		ErrorMessage: fmt.Sprintf(
			"RequestId: %s Error: Runtime exited with error: exit status %d", reqID, s.exitCode.Load(),
		),
	}, jsonx.V1())

	return body
}

// handleNext serves GET /2018-06-01/runtime/invocation/next.
// It blocks until an invocation is available, then returns the payload with runtime headers.
func (s *runtimeServer) handleNext(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)

		return
	}

	s.exts.awaitInit(r.Context())
	s.tel.initFinished(time.Now(), "")
	s.tel.runtimeNext(time.Now())
	s.exts.awaitIdle(r.Context())
	s.tel.invokePhaseEnded(r.Context(), time.Now())

	select {
	case inv := <-s.queue:
		s.pending.Store(inv.requestID, inv)
		w.Header().Set("Lambda-Runtime-Aws-Request-Id", inv.requestID)
		w.Header().Set("Lambda-Runtime-Deadline-Ms", strconv.FormatInt(inv.deadline.UnixMilli(), 10))
		fnARN := s.functionARN()
		w.Header().Set("Lambda-Runtime-Invoked-Function-Arn", fnARN)
		if inv.clientContext != "" {
			w.Header().Set("Lambda-Runtime-Client-Context", inv.clientContext)
		}
		trace := ""
		if s.traceActive.Load() {
			trace = newTraceHeader(time.Now())
			w.Header().Set("Lambda-Runtime-Trace-Id", trace)
		}

		s.logs.begin(inv.requestID)
		s.tel.invokeStarted(inv.requestID, trace, time.Now())
		s.exts.fanoutInvoke(inv.requestID, inv.deadline, fnARN, trace)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(inv.payload)
	case <-r.Context().Done():
		// Container disconnected or request cancelled — do nothing.
	case <-s.closing:
	}
}

// handleInvocationResult serves:
//
//	POST /2018-06-01/runtime/invocation/{requestId}/response
//	POST /2018-06-01/runtime/invocation/{requestId}/error
func (s *runtimeServer) handleInvocationResult(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)

		return
	}

	const prefix = "/2018-06-01/runtime/invocation/"

	rest := strings.TrimPrefix(r.URL.Path, prefix)
	parts := strings.SplitN(rest, "/", invocationPathParts)

	if len(parts) != invocationPathParts {
		http.Error(w, "invalid path", http.StatusBadRequest)

		return
	}

	requestID := parts[0]
	action := parts[1] // "response" or "error"

	readStart := time.Now()
	body, readErr := io.ReadAll(http.MaxBytesReader(w, r.Body, maxInvocationResponseBytes))
	readEnd := time.Now()

	defer r.Body.Close()

	if readErr != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](readErr); ok {
			http.Error(w, "response payload too large", http.StatusRequestEntityTooLarge)

			return
		}

		// Log but continue — partial body may still be useful.
		logger.Load(r.Context()).
			WarnContext(r.Context(), "lambda: error reading invocation result body", "requestID", requestID, "error", readErr)
	}

	raw, ok := s.pending.LoadAndDelete(requestID)
	if !ok {
		http.Error(w, "request not found", http.StatusNotFound)

		return
	}

	inv, isInv := raw.(*pendingInvocation)
	if !isInv {
		logger.Load(r.Context()).ErrorContext(r.Context(), "lambda: unexpected type in pending invocations map")
		http.Error(w, "internal error", http.StatusInternalServerError)

		return
	}

	s.tel.runtimeDone(requestID, action == statusError,
		functionErrorType(r.Header.Get("Lambda-Runtime-Function-Error-Type"), body), len(body), readStart, readEnd)

	if inv.sealInline {
		s.logs.finish(r.Context(), requestID, false)
	} else {
		s.logs.finishAsync(context.WithoutCancel(r.Context()), requestID)
	}

	inv.result <- invocationResult{
		payload:    body,
		statusCode: http.StatusOK,
		headers:    r.Header.Clone(),
		isError:    action == "error",
	}

	w.WriteHeader(http.StatusAccepted)
}

// handleInitError serves POST /2018-06-01/runtime/init/error.
// Called by a container that fails to initialize.
func (s *runtimeServer) handleInitError(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)

		return
	}

	body, readErr := io.ReadAll(http.MaxBytesReader(w, r.Body, maxInvocationResponseBytes))
	defer r.Body.Close()

	if readErr != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](readErr); ok {
			http.Error(w, "init error payload too large", http.StatusRequestEntityTooLarge)

			return
		}

		// Log but continue — partial body may still be useful.
		logger.Load(r.Context()).WarnContext(r.Context(), "lambda: error reading init error body", "error", readErr)
	}

	logger.Load(r.Context()).ErrorContext(r.Context(), "lambda runtime init error", "error", string(body))

	s.setShutdownReason(shutdownReasonFailure)
	s.tel.initFinished(time.Now(), functionErrorType(r.Header.Get("Lambda-Runtime-Function-Error-Type"), body))
	s.failPending(body)

	w.WriteHeader(http.StatusAccepted)
}

// functionARN is the ARN reported to the runtime and extensions as the invoked function.
func (s *runtimeServer) functionARN() string {
	s.exts.mu.RLock("functionARN")
	defer s.exts.mu.RUnlock()

	if s.exts.meta.functionARN != "" {
		return s.exts.meta.functionARN
	}

	return arn.Build("lambda", config.DefaultRegion, config.DefaultAccountID, "function:unknown")
}

// failPending delivers an init error to the first pending invocation so the caller
// gets an immediate error response instead of timing out.
func (s *runtimeServer) failPending(body []byte) {
	s.pending.Range(func(key, value any) bool {
		inv, ok := value.(*pendingInvocation)
		if !ok {
			return true
		}

		s.logs.finish(context.Background(), inv.requestID, false)

		select {
		case inv.result <- invocationResult{payload: body, isError: true, statusCode: http.StatusOK}:
		default:
		}

		s.pending.Delete(key)

		return false // stop after first
	})
}
