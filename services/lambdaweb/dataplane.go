package lambdaweb

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/blackbirdworks/gopherstack/pkgs/httpclient"
	"github.com/blackbirdworks/gopherstack/pkgs/httputils"
	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
)

// Platform error types carried in the lambda-web-error-type response header.
const (
	errMalformedRequest       = "Platform.MalformedRequest"
	errInvalidEndpoint        = "Platform.InvalidEndpoint"
	errUnsupportedHTTPVersion = "Platform.UnsupportedHttpVersion"
	errEndpointNotActive      = "Platform.EndpointNotActive"
	errRevisionNotActive      = "Platform.RevisionNotActive"
	errEndpointDisabled       = "Platform.EndpointDisabled"
	errEndpointRateThrottle   = "Platform.EndpointRequestThrottle"
	errEndpointMaxEnvThrottle = "Platform.EndpointMaxEnvThrottle"
	errRequestTimeout         = "Runtime.RequestTimeout"
	errUnreachable            = "Runtime.Unreachable"
	errTimeoutListen          = "Application.TimeoutListenError"
	errAccountVCPUThrottle    = "Platform.AccountActiveVCPUArm64Throttle"
	errAccountRateThrottle    = "Platform.AccountRequestThrottle"

	errEndpointConcurrentInitThrottle = "Platform.EndpointConcurrentInitThrottle"
	errCannotAssumeRoleType           = "Platform.CannotAssumeRole"
	errKMSDecryptionType              = "Platform.KMSDecryptionError"

	hdrRequestID    = "Lambda-Web-Request-Id"
	hdrEndpointName = "Lambda-Web-Endpoint-Name"
	hdrLogStream    = "Lambda-Web-Logstream"
	hdrErrorType    = "Lambda-Web-Error-Type"
	hdrContentSHA   = "X-Amz-Content-Sha256"
	// hdrCallerRegion names the target Region nearest the caller; the emulator has no latency measurements.
	hdrCallerRegion = "X-Gopherstack-Caller-Region"

	hostInfix     = ".lambda-web."
	hostSuffixAWS = ".on.aws"
	hostSuffixLoc = ".localhost"

	sigV4RegionalAlgo = "AWS4-HMAC-SHA256"
	sigV4aAlgo        = "AWS4-ECDSA-P256-SHA256"
	sigV4ServiceIdx   = 3
	sigV4aServiceIdx  = 2
	maxHeaderBytes    = 128 * 1024
)

func methodAllowed(m string) bool {
	switch m {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodOptions,
		http.MethodDelete:
		return true
	}

	return false
}

func hopHeaders() []string {
	return []string{
		"Connection", "Keep-Alive", "Upgrade", "Expect", "Te", "Trailer", "Proxy-Authenticate",
		"Proxy-Authorization", "Proxy-Connection", "X-Real-Ip", "X-Http-Method-Override", "X-Http-Method",
		"X-Method-Override",
	}
}

// IsEndpointHost reports whether host names a web function endpoint domain
// (<id>.<shard>.lambda-web.<region>.on.aws, <id>.lambda-web.global.on.aws, or the same under .localhost).
func IsEndpointHost(host string) bool {
	_, ok := canonicalDomain(host)

	return ok
}

// canonicalDomain maps a Host header to the endpoint domain it names, in its ".on.aws" form.
func canonicalDomain(host string) (string, bool) {
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}

	host = strings.TrimSuffix(host, ".")

	rest, ok := strings.CutSuffix(strings.ToLower(host), hostSuffixAWS)
	if !ok {
		rest, ok = strings.CutSuffix(strings.ToLower(host), hostSuffixLoc)
	}

	if !ok || !strings.Contains(rest, hostInfix) {
		return "", false
	}

	return rest + hostSuffixAWS, true
}

func (b *InMemoryBackend) findEndpointLocked(domain string) *Endpoint {
	for _, e := range b.endpoints.All() {
		if e.DomainName == domain {
			return e
		}

		for _, d := range e.RegionDomains {
			if d == domain {
				return e
			}
		}
	}

	return nil
}

// ServeEndpoint serves r when its Host names a web function endpoint. It reports false for any other host.
func (b *InMemoryBackend) ServeEndpoint(w http.ResponseWriter, r *http.Request) bool {
	domain, ok := canonicalDomain(r.Host)
	if !ok {
		return false
	}

	reqID := newRequestID()
	w.Header().Set(hdrRequestID, reqID)

	if rejectRequest(w, r, domain) {
		return true
	}

	ep, serve, status, reason := b.activeEndpoint(domain, r.Header.Get(hdrCallerRegion))
	if ep == nil {
		platformError(w, status, reason, "")

		return true
	}

	b.sweepIfDue()

	cw := &captureWriter{ResponseWriter: w}
	rm := &requestMetrics{start: b.run.now(), cw: cw, serve: serve}
	defer b.recordRequest(ep, cw, rm)

	if !b.authorize(cw, r, ep) {
		return true
	}

	key := endpointKey(ep.Region, ep.FunctionName, ep.Name)
	if serve != ep.Region {
		key += "@" + serve
	}

	if rejected := b.run.admitRate(serve, key, ep.RateLimit, b.run.now()); rejected != "" {
		code := http.StatusTooManyRequests

		switch rejected {
		case errEndpointDisabled:
			code = http.StatusServiceUnavailable
		case errAccountRateThrottle:
			rm.throttle = "AccountRequestThrottles"
		default:
			rm.throttle = "EndpointRequestThrottles"
		}

		platformError(cw, code, rejected, "")

		return true
	}

	b.proxy(cw, r, ep, reqID, serve, rm)

	return true
}

func rejectRequest(w http.ResponseWriter, r *http.Request, domain string) bool {
	switch {
	case !methodAllowed(r.Method):
		platformError(w, http.StatusBadRequest, errMalformedRequest, "Unsupported HTTP method.")
	case r.ProtoMajor != 1 || r.ProtoMinor != 1:
		platformError(w, http.StatusHTTPVersionNotSupported, errUnsupportedHTTPVersion, "Only HTTP/1.1 is supported.")
	case headBytes(r) > maxHeaderBytes:
		platformError(w, http.StatusRequestHeaderFieldsTooLarge, "Platform.HeaderTooLarge", "")
	case strings.ToLower(hostOnly(r.Host)) != hostOnly(r.Host) && domain != "":
		platformError(w, http.StatusNotFound, errInvalidEndpoint, "")
	default:
		return false
	}

	return true
}

func hostOnly(host string) string {
	if h, _, err := net.SplitHostPort(host); err == nil {
		return h
	}

	return host
}

// headBytes is the size of the request head as the client sent it: request line, every header line and the
// terminating blank line.
func headBytes(r *http.Request) int {
	n := len(r.Method) + len(" ") + len(r.RequestURI) + len(" HTTP/1.1\r\n")
	n += len("Host: ") + len(r.Host) + len("\r\n")

	for k, vs := range r.Header {
		for _, v := range vs {
			n += len(k) + len(": ") + len(v) + len("\r\n")
		}
	}

	return n + len("\r\n")
}

// activeEndpoint resolves the endpoint a domain names and the Region that serves the request, and requires both to
// be Active. A PerRegion domain is served by its own Region; the MultiRegion global domain by the target Region
// named in the caller-region hint, else the home Region.
func (b *InMemoryBackend) activeEndpoint(domain, hint string) (*Endpoint, string, int, string) {
	b.mu.Lock("activeEndpoint")
	defer b.mu.Unlock()

	b.advanceLocked()

	e := b.findEndpointLocked(domain)
	if e == nil {
		return nil, "", http.StatusNotFound, errInvalidEndpoint
	}

	if f, ok := b.functions.Get(functionKey(e.Region, e.FunctionName)); !ok || f.State == stateDeleting {
		return nil, "", http.StatusNotFound, errInvalidEndpoint
	}

	if e.State != stateActive {
		return nil, "", http.StatusConflict, errEndpointNotActive
	}

	serve := serveRegion(e, domain, hint)
	view := b.endpointView(e)

	weights, ok := servingWeights(e, serve, view.Weights)
	if !ok {
		return nil, "", http.StatusConflict, errEndpointNotActive
	}

	view.Weights = weights

	return view, serve, 0, ""
}

// serveRegion picks the Region that serves a request to domain.
func serveRegion(e *Endpoint, domain, hint string) string {
	switch e.Type {
	case endpointPerRegion:
		for region, d := range e.RegionDomains {
			if d == domain {
				return region
			}
		}
	case endpointMultiRegion:
		if slices.Contains(e.Regions, hint) {
			return hint
		}
	}

	return e.Region
}

// SetSigV4Secret sets the secret IamAuth endpoints verify signatures against; empty means "test".
func (b *InMemoryBackend) SetSigV4Secret(secret string) {
	b.mu.Lock("SetSigV4Secret")
	defer b.mu.Unlock()

	b.sigV4Secret = secret
}

// authorize enforces the endpoint's authType; ApplicationManaged requests only lose their AWS signature.
func (b *InMemoryBackend) authorize(w http.ResponseWriter, r *http.Request, ep *Endpoint) bool {
	auth := r.Header.Get("Authorization")

	if ep.AuthType == authIam {
		if !b.validSignature(r, ep, auth) || !b.policyAllowsInvoke(r, ep, auth) {
			w.Header().Set("X-Amzn-Errortype", "AccessDeniedException")
			http.Error(w, `{"Message":"Forbidden"}`, http.StatusForbidden)

			return false
		}
	}

	if strings.HasPrefix(auth, "AWS4-") {
		r.Header.Del("Authorization")
		r.Header.Del("X-Amz-Security-Token")
	}

	return true
}

func (b *InMemoryBackend) validSignature(r *http.Request, ep *Endpoint, auth string) bool {
	if r.Header.Get(hdrContentSHA) == "" || sigService(auth) != serviceName {
		return false
	}

	b.mu.RLock("sigV4Secret")
	secret := b.sigV4Secret
	b.mu.RUnlock()

	switch {
	case ep.Type == endpointMultiRegion:
		return strings.HasPrefix(auth, sigV4aAlgo+" ") && httputils.NewSigV4Validator(secret).VerifyV4a(r) == nil
	case strings.HasPrefix(auth, sigV4RegionalAlgo+" "):
		return httputils.NewSigV4Validator(secret).Verify(r) == nil
	}

	return false
}

func sigService(auth string) string {
	_, after, ok := strings.Cut(auth, "Credential=")
	if !ok {
		return ""
	}

	cred, _, _ := strings.Cut(after, ",")
	parts := strings.Split(strings.TrimSpace(cred), "/")

	idx := sigV4ServiceIdx
	if strings.HasPrefix(auth, sigV4aAlgo+" ") {
		idx = sigV4aServiceIdx
	}

	if len(parts) > idx {
		return parts[idx]
	}

	return ""
}

func platformError(w http.ResponseWriter, status int, errType, msg string) {
	if errType != "" {
		w.Header().Set(hdrErrorType, errType)
	}

	if msg == "" {
		msg = http.StatusText(status)
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.MarshalEncode(jsontext.NewEncoder(w, jsonx.V1()), map[string]string{"message": msg})
}

// proxy picks a revision by weight and forwards the request to one of its execution environments.
func (b *InMemoryBackend) proxy(
	w http.ResponseWriter,
	r *http.Request,
	ep *Endpoint,
	reqID, serve string,
	rm *requestMetrics,
) {
	revID, ok := b.run.pick(ep.Weights)
	if !ok {
		platformError(w, http.StatusConflict, errRevisionNotActive, "")

		return
	}

	cp := b.revisionForLaunch(revisionKey(ep.Region, ep.FunctionName, revID))

	if cp == nil || cp.State != stateActive {
		platformError(w, http.StatusConflict, errRevisionNotActive, "")

		return
	}

	timeout := time.Duration(cp.ServiceConfig.TimeoutSeconds) * time.Second
	ctx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()

	rm.scope = scopeOf(ep, serve)

	lease, th, err := b.run.acquire(ctx, cp, serve, b.capacityFor(ep, cp, reqID, serve))
	if th != throttleNone {
		rm.throttle = th.metric()
		platformError(w, http.StatusTooManyRequests, th.errType(), "")

		return
	}

	if err != nil {
		b.environmentFailed(ctx, w, cp, err)

		return
	}

	rm.lease = lease
	defer func() { lease.done(rm.cw.bytes) }()

	env := lease.inst.env
	host, port := env.Addr()

	payload, err := bufferBody(ctx, w, r)
	if err != nil {
		bodyFailed(ctx, w, err)

		return
	}

	out, err := b.outbound(ctx, r, payload, ep, reqID, net.JoinHostPort(host, strconv.Itoa(port)))
	if err != nil {
		platformError(w, http.StatusBadGateway, errTimeoutListen, "")

		return
	}

	resp, err := b.httpClient().Do(out)
	if err != nil {
		upstreamFailed(ctx, w, err)

		return
	}
	defer resp.Body.Close()

	copyResponse(w, resp, reqID, lease.inst.stream)
}

// revisionForLaunch returns a copy of the revision with its environment in the clear, or nil when it is gone. A
// revision whose environment cannot be decrypted carries the error for the launch preflight; the next launch retries.
func (b *InMemoryBackend) revisionForLaunch(key string) *Revision {
	b.mu.RLock("proxyRevision")
	rev, found := b.revisions.Get(key)

	if found && (len(rev.EnvCiphertext) == 0 || rev.plainEnv != nil) {
		cp := rev.clone()
		if len(rev.EnvCiphertext) > 0 {
			cp.ServiceConfig.EnvironmentVariables = maps.Clone(rev.plainEnv)
		}

		b.mu.RUnlock()

		return cp
	}

	b.mu.RUnlock()

	if !found {
		return nil
	}

	b.mu.Lock("proxyRevisionHydrate")
	defer b.mu.Unlock()

	if rev, found = b.revisions.Get(key); !found {
		return nil
	}

	cp, err := b.revealLocked(rev)
	cp.envErr = err

	return cp
}

func scopeOf(ep *Endpoint, serve string) []string {
	out := make([]string, 0, len(ep.Weights))
	for _, w := range ep.Weights {
		out = append(out, servedKey(ep.Region, serve, ep.FunctionName, w.RevisionID))
	}

	return out
}

func (b *InMemoryBackend) capacityFor(ep *Endpoint, rev *Revision, reqID, serve string) capacity {
	_, logs, _, _ := b.environmentServices()
	if !b.logsAllowed(rev) {
		logs = nil
	}

	perEnv := rev.ServiceConfig.MaxConcurrencyPerEnvironment
	if perEnv < 1 {
		perEnv = defaultConcurrency
	}

	return capacity{
		logs: logs, metrics: b.metricEmitter(), preflight: b.preflight, maxEnv: ep.MaxEnvironments,
		scope: scopeOf(ep, serve), reqID: reqID, endpoint: ep.Name, perEnv: perEnv,
		regionMax: maxTotalArmVCpus / vcpusPerEnv, initMax: b.run.initMaxValue(),
	}
}

func (b *InMemoryBackend) environmentFailed(ctx context.Context, w http.ResponseWriter, rev *Revision, err error) {
	switch {
	case errors.Is(err, errEngineUnavailable), errors.Is(err, ErrRuntimeUnavailable):
		platformError(w, http.StatusServiceUnavailable, "", err.Error())
	case errors.Is(err, errCannotAssumeRole):
		platformError(w, http.StatusBadGateway, errCannotAssumeRoleType, err.Error())
	case errors.Is(err, errKMSDecryption):
		platformError(w, http.StatusBadGateway, errKMSDecryptionType, err.Error())
	case errors.Is(err, ErrCodeUnavailable):
		b.failRevision(rev.Region, rev.FunctionName, rev.ID, "The deployment package could not be read.")
		platformError(w, http.StatusConflict, errRevisionNotActive, "")
	case ctx.Err() != nil:
		platformError(w, http.StatusGatewayTimeout, errRequestTimeout, "")
	default:
		platformError(w, http.StatusBadGateway, errTimeoutListen, "")
	}
}

func upstreamFailed(ctx context.Context, w http.ResponseWriter, err error) {
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		platformError(w, http.StatusGatewayTimeout, errRequestTimeout, "")
	case errors.Is(err, context.Canceled):
		platformError(w, http.StatusBadGateway, "", "")
	default:
		platformError(w, http.StatusServiceUnavailable, errUnreachable, "")
	}
}

// SetUpstreamTransport routes requests to execution environments through rt instead of the default transport.
func (b *InMemoryBackend) SetUpstreamTransport(rt http.RoundTripper) {
	b.run.mu.Lock("SetUpstreamTransport")
	defer b.run.mu.Unlock()

	b.run.client = &http.Client{
		Transport:     rt,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

func (b *InMemoryBackend) httpClient() *http.Client {
	b.run.mu.Lock("httpClient")
	defer b.run.mu.Unlock()

	if b.run.client == nil {
		c := httpclient.New(0)
		c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
		b.run.client = c
	}

	return b.run.client
}

// maxPresizedBody caps the allocation made from a client-declared Content-Length.
const maxPresizedBody = 8 << 20

// maxRequestBody bounds the memory a buffered request body may take; the Web Functions documentation states no
// request payload limit, so this is an emulator safety bound.
const maxRequestBody = 32 << 20

var errBodyTooLarge = errors.New("request body exceeds the buffering limit")

type bodyResult struct {
	err  error
	data []byte
}

// bufferBody reads the whole request body: Lambda delivers it in full before the application responds. The read
// stops at the invocation deadline and never holds more than maxRequestBody bytes.
func bufferBody(ctx context.Context, w http.ResponseWriter, r *http.Request) ([]byte, error) {
	if r.Body == nil || r.Body == http.NoBody {
		return nil, nil
	}

	if r.ContentLength > maxRequestBody {
		return nil, errBodyTooLarge
	}

	if dl, ok := ctx.Deadline(); ok {
		_ = http.NewResponseController(w).SetReadDeadline(dl)
	}

	done := make(chan bodyResult, 1)

	go func() {
		data, err := readBounded(r.Body, r.ContentLength)
		done <- bodyResult{data: data, err: err}
	}()

	select {
	case res := <-done:
		return res.data, res.err
	case <-ctx.Done():
		return nil, fmt.Errorf("reading request body: %w", ctx.Err())
	}
}

func readBounded(body io.Reader, declared int64) ([]byte, error) {
	if declared > 0 && declared <= maxPresizedBody {
		buf := make([]byte, declared)
		if _, err := io.ReadFull(body, buf); err != nil {
			return nil, err //nolint:wrapcheck // surfaced as a 400 by the caller
		}

		return buf, nil
	}

	data, err := io.ReadAll(io.LimitReader(body, maxRequestBody+1))
	if err != nil {
		return nil, err //nolint:wrapcheck // surfaced as a 400 by the caller
	}

	if len(data) > maxRequestBody {
		return nil, errBodyTooLarge
	}

	return data, nil
}

func bodyFailed(ctx context.Context, w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, errBodyTooLarge):
		w.Header().Set("Connection", "close")
		platformError(w, http.StatusRequestEntityTooLarge, "", "The request body is too large.")
	case ctx.Err() != nil:
		upstreamFailed(ctx, w, err)
	default:
		platformError(w, http.StatusBadRequest, errMalformedRequest, "")
	}
}

func (b *InMemoryBackend) outbound(
	ctx context.Context, r *http.Request, payload []byte, ep *Endpoint, reqID, addr string,
) (*http.Request, error) {
	target := "http://" + addr + r.URL.RequestURI()

	var body io.Reader = http.NoBody
	if len(payload) > 0 {
		body = bytes.NewReader(payload)
	}

	out, err := http.NewRequestWithContext(ctx, r.Method, target, body) //nolint:gosec // addr is our own environment
	if err != nil {
		return nil, err //nolint:wrapcheck // surfaced as a 502 by the caller
	}

	out.Header = r.Header.Clone()

	for _, v := range r.Header.Values("Connection") {
		for name := range strings.SplitSeq(v, ",") {
			out.Header.Del(strings.TrimSpace(name))
		}
	}

	for _, h := range hopHeaders() {
		out.Header.Del(h)
	}

	out.Header.Del(hdrCallerRegion)

	for k := range out.Header {
		if strings.HasPrefix(strings.ToLower(k), "lambda-web-") {
			out.Header.Del(k)
		}
	}

	if ip, _, splitErr := net.SplitHostPort(r.RemoteAddr); splitErr == nil {
		out.Header.Add("X-Forwarded-For", ip)
	}

	canonical, _ := canonicalDomain(r.Host)
	out.Host = canonical
	out.Header.Set(hdrRequestID, reqID)
	out.Header.Set(hdrEndpointName, ep.Name)

	return out, nil
}

func copyResponse(w http.ResponseWriter, resp *http.Response, reqID, logStream string) {
	h := w.Header()

	for k, vs := range resp.Header {
		h.Del(k)

		for _, v := range vs {
			h.Add(k, v)
		}
	}

	for _, name := range hopHeaders() {
		h.Del(name)
	}

	h.Del("Trailer")
	h.Del("Transfer-Encoding")

	h.Set(hdrRequestID, reqID)

	if logStream != "" {
		h.Set(hdrLogStream, logStream)
	}

	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

// EndpointAuthType returns the authType of the endpoint a Host header names, or "" when none matches.
func (b *InMemoryBackend) EndpointAuthType(host string) string {
	domain, ok := canonicalDomain(host)
	if !ok {
		return ""
	}

	b.mu.RLock("EndpointAuthType")
	defer b.mu.RUnlock()

	if e := b.findEndpointLocked(domain); e != nil {
		return e.AuthType
	}

	return ""
}

func (r *runtimeState) initMaxValue() int {
	r.mu.RLock("initMaxValue")
	defer r.mu.RUnlock()

	return r.initMax
}
