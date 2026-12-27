package s3

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/google/uuid"
	"github.com/labstack/echo/v5"

	"github.com/blackbirdworks/gopherstack/pkgs/apptrace"
	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	"github.com/blackbirdworks/gopherstack/pkgs/config"
	"github.com/blackbirdworks/gopherstack/pkgs/credcheck"
	"github.com/blackbirdworks/gopherstack/pkgs/cwmetric"
	"github.com/blackbirdworks/gopherstack/pkgs/httputils"
	"github.com/blackbirdworks/gopherstack/pkgs/logger"
	"github.com/blackbirdworks/gopherstack/pkgs/roleauth"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	"github.com/blackbirdworks/gopherstack/pkgs/xmlappend"
)

// regionContextKey is used to store the AWS region in request context.
type regionContextKey struct{}

// regionFromRequest resolves the request region from the central awsmeta context
// (populated by the global awsMetaMiddleware using the SigV4 scope / X-Amz-Region),
// keeping S3 consistent with the rest of the stack. When awsmeta is not populated
// (e.g. the handler is invoked directly in tests without the middleware) it falls
// back to the shared request extractor.
func regionFromRequest(r *http.Request, defaultRegion string) string {
	if region := awsmeta.Region(r.Context()); region != "" {
		return region
	}

	return httputils.ExtractRegionFromRequest(r, defaultRegion)
}

const (
	tagKeyValueParts = 2
	defaultMaxKeys   = 1000

	ChecksumCRC32     = "CRC32"
	ChecksumCRC32C    = "CRC32C"
	ChecksumSHA1      = "SHA1"
	ChecksumSHA256    = "SHA256"
	ChecksumSHA512    = "SHA512"
	ChecksumXXHASH64  = "XXHASH64"
	ChecksumXXHASH3   = "XXHASH3"
	ChecksumXXHASH128 = "XXHASH128"
	ChecksumMD5       = "MD5"
	storageStandard   = "STANDARD"
	statusEnabled     = "Enabled"

	maxDeleteObjects = 1000
)

// S3Handler implements the S3-compatible service for object storage operations.
//
//nolint:revive // Stuttering preferred here for clarity per Plan.md
type S3Handler struct {
	kmsKeys         KMSKeyChecker
	mfaValidator    MFATokenValidator
	creds           *credcheck.Store
	clock           func() time.Time
	notifyAuth      roleauth.Authorizer
	notificationCtx context.Context
	Backend         StorageBackend
	metrics         cwmetric.Sink
	observer        atomic.Pointer[requestObserverHolder]
	notifier        NotificationDispatcher
	janitor         *Janitor
	// pendingObjectLambdaRequests holds in-flight WriteGetObjectResponse tokens
	// (request-scoped bookkeeping, not backend state; see object_lambda.go).
	pendingObjectLambdaRequests sync.Map
	Endpoint                    string
	// PresignSecret, when non-empty, enables cryptographic SigV4 verification
	// of header and presigned-URL signatures; empty checks structure/expiry only.
	PresignSecret  string
	DefaultRegion  string
	notificationMu sync.RWMutex
	// SkipKMSKeyValidation accepts SSE-KMS key ids KMS does not know.
	SkipKMSKeyValidation bool
	// DisableBucketCORS ignores per-bucket CORS configuration.
	DisableBucketCORS bool
}

// NewHandler creates a new S3 Handler with the given backend.
func NewHandler(backend StorageBackend) *S3Handler {
	return &S3Handler{
		Backend:         backend,
		DefaultRegion:   config.DefaultRegion,
		notificationCtx: context.Background(),
	}
}

// WithPresignValidation enables cryptographic SigV4 verification of
// presigned-URL signatures, checking each signature against the given secret.
// A blank secret defaults to "test" (the conventional dummy credential). When
// never called, presigned URLs are validated on structure and expiry only.
func (h *S3Handler) WithPresignValidation(secret string) *S3Handler {
	if secret == "" {
		secret = "test"
	}
	h.PresignSecret = secret

	return h
}

// KMSKeyChecker reports whether an SSE-KMS key id (id, ARN or alias) exists.
type KMSKeyChecker interface {
	KMSKeyExists(ctx context.Context, keyID string) bool
}

// SetKMSKeyChecker enables SSE-KMS key existence validation against KMS.
func (h *S3Handler) SetKMSKeyChecker(k KMSKeyChecker) { h.kmsKeys = k }

// WithJanitor attaches a background janitor to the handler.
func (h *S3Handler) WithJanitor(settings Settings, taskTimeout ...time.Duration) *S3Handler {
	h.DefaultRegion = settings.DefaultRegion
	if h.DefaultRegion == "" {
		h.DefaultRegion = config.DefaultRegion
	}
	if memBackend, ok := h.Backend.(*InMemoryBackend); ok {
		memBackend.SetDefaultRegion(h.DefaultRegion)
		j := NewJanitor(memBackend, settings)
		if len(taskTimeout) > 0 {
			j.TaskTimeout = taskTimeout[0]
		}
		h.janitor = j
	}

	return h
}

// StartWorker starts the background janitor if it is configured.
func (h *S3Handler) StartWorker(ctx context.Context) error {
	func() {
		h.notificationMu.Lock()
		defer h.notificationMu.Unlock()

		h.notificationCtx = ctx
	}()

	// Wire the service context into the backend so background replication is
	// parented to it (cancelled on shutdown) rather than to request contexts.
	if b, ok := h.Backend.(*InMemoryBackend); ok {
		b.SetServiceContext(ctx)
	}

	if h.janitor != nil {
		go h.janitor.Run(ctx)
	}

	return nil
}

func (h *S3Handler) notificationDispatchContext() context.Context {
	h.notificationMu.RLock()
	defer h.notificationMu.RUnlock()

	if h.notificationCtx != nil {
		return h.notificationCtx
	}

	return context.Background()
}

// notificationLinkedContext is the detached dispatch context carrying the
// originating request's trace identity, so notification fan-out spans nest
// under the request.
func (h *S3Handler) notificationLinkedContext(reqCtx context.Context) context.Context {
	return apptrace.Link(reqCtx, h.notificationDispatchContext())
}

// SetNotificationDispatcher attaches a NotificationDispatcher that delivers
// S3 event notifications to SQS/SNS/Lambda targets on PutObject and DeleteObject.
func (h *S3Handler) SetNotificationDispatcher(d NotificationDispatcher) {
	h.notifier = d

	if md, ok := d.(*inMemoryNotificationDispatcher); ok {
		if br, brOk := h.Backend.(interface{ BucketRegion(string) string }); brOk {
			md.bucketRegion = br.BucketRegion
		}
	}
}

type s3Metrics struct {
	operation string
	bucket    string
}

type s3ContextKey struct{}

var s3Key = s3ContextKey{} //nolint:gochecknoglobals // unexported context key used internally

func (h *S3Handler) setOperation(ctx context.Context, op string) {
	if m, ok := ctx.Value(s3Key).(*s3Metrics); ok {
		m.operation = op
	}
}

// GetSupportedOperations returns a list of supported S3 operations.
func (h *S3Handler) GetSupportedOperations() []string {
	return append(s3CoreOperations(), s3ExtendedOperations()...)
}

// Regions returns all regions with buckets in the backend.
// Returns an empty slice when not using the in-memory backend.
func (h *S3Handler) Regions() []string {
	if b, ok := h.Backend.(*InMemoryBackend); ok {
		return b.Regions()
	}

	return []string{}
}

// ChaosServiceName returns the lowercase AWS service name for fault rule matching.
func (h *S3Handler) ChaosServiceName() string { return "s3" }

// ChaosOperations returns all operations that can be fault-injected.
func (h *S3Handler) ChaosOperations() []string { return h.GetSupportedOperations() }

// ChaosRegions returns all regions this S3 instance handles.
func (h *S3Handler) ChaosRegions() []string {
	regions := h.Regions()
	if len(regions) == 0 {
		return []string{h.DefaultRegion}
	}

	return regions
}

// BucketsByRegion returns buckets in the given region (all if empty).
// Returns an empty slice when not using the in-memory backend.
func (h *S3Handler) BucketsByRegion(region string) []types.Bucket {
	if b, ok := h.Backend.(*InMemoryBackend); ok {
		return b.BucketsByRegion(region)
	}

	return []types.Bucket{}
}

// Handler returns the Echo handler function for S3 requests.
func (h *S3Handler) Handler() echo.HandlerFunc {
	inner := h.serveHandler()

	return func(c *echo.Context) error {
		if !h.metrics.Enabled() && h.observer.Load() == nil {
			return inner(c)
		}

		start := time.Now()

		var firstByte time.Duration

		if resp, uerr := echo.UnwrapResponse(c.Response()); uerr == nil {
			resp.Before(func() {
				if firstByte == 0 {
					firstByte = time.Since(start)
				}
			})
		}

		err := inner(c)
		h.emitRequestMetrics(c, start, firstByte)
		h.observeRequest(c)

		return err
	}
}

func logS3Request(ctx context.Context, method, bucket, key string) {
	if logger.Enabled(ctx, slog.LevelDebug) {
		logger.Load(ctx).DebugContext(ctx, "S3 request", "method", method, "bucket", bucket, "key", key)
	}
}

func (h *S3Handler) serveHandler() echo.HandlerFunc {
	return func(c *echo.Context) error {
		ctx := c.Request().Context()
		metrics := &s3Metrics{operation: "Unknown"}
		ctx = context.WithValue(ctx, s3Key, metrics)

		// Resolve region from the central awsmeta context and thread it onto the
		// internal regionContextKey the backend reads.
		region := regionFromRequest(c.Request(), h.DefaultRegion)
		ctx = context.WithValue(ctx, regionContextKey{}, region)

		ctx, ok := h.checkCredentials(ctx, c.Response(), c.Request())
		if !ok {
			return nil
		}

		requestWithCtx := c.Request().WithContext(ctx)
		c.SetRequest(requestWithCtx)

		origResp := c.Response()
		c.SetResponse(&xmlnsWriter{ResponseWriter: origResp})
		defer c.SetResponse(origResp)

		sw := httputils.NewResponseWriter(c.Response())
		// Set standard S3 headers for every response for realism and SDK compatibility.
		sw.Header().Set("X-Amz-Request-Id", uuid.NewString())
		sw.Header().Set("X-Amz-Id-2", uuid.NewString()) // Mock ID-2

		// Validate presigned URL expiry before processing.
		presigned := isPresignedRequest(requestWithCtx)
		if presigned &&
			!h.validatePresignedRequest(ctx, sw, requestWithCtx) {
			return nil
		}

		// Validate the Authorization header (SigV4/SigV2) for non-presigned
		// requests. Structure/expiry are always checked; the cryptographic
		// signature is only recomputed when a PresignSecret is configured.
		if !presigned &&
			!h.verifyHeaderAuth(ctx, sw, requestWithCtx) {
			return nil
		}

		// WriteGetObjectResponse targets a literal path ("/WriteGetObjectResponse",
		// no query -- s3@v1.106.5 serializers.go:
		// awsRestxml_serializeOpWriteGetObjectResponse) rather than a normal
		// /{bucket}/{key} request, so it must be intercepted before bucket-name
		// resolution: the path segment "WriteGetObjectResponse" contains
		// uppercase letters and fails IsValidBucketName, which previously made
		// resolveBucketAndKey reject every real WriteGetObjectResponse call with
		// 400 InvalidBucketName before this handler's own dead ?writeGetObjectResponse
		// query check ever ran.
		if isWriteGetObjectResponseRequest(requestWithCtx) {
			h.handleWriteGetObjectResponse(ctx, sw, requestWithCtx)

			return nil
		}

		bucketName, key, ok := h.resolveBucketAndKey(ctx, sw, requestWithCtx)

		if !ok {
			return nil
		}

		metrics.bucket = bucketName

		logS3Request(ctx, requestWithCtx.Method, bucketName, key)

		if bucketName == "" {
			h.handleRootRequest(ctx, sw, requestWithCtx)

			return nil
		}

		// Set CORS headers on the actual response before any handler writes
		// a status: preflight (OPTIONS) is handled separately below, this
		// covers the GET/PUT/etc. a browser sends after a passing preflight.
		h.applyCORSActualResponseHeaders(ctx, sw, requestWithCtx, bucketName)

		// Enforce SigV4 region scoping: if the bucket exists in a region other
		// than the one the request signed for, return 301 PermanentRedirect with
		// the bucket's true region in the x-amz-bucket-region header (matching
		// real S3 so SDK redirect-followers work transparently).
		if !h.enforceBucketRegion(ctx, sw, requestWithCtx, bucketName, region) {
			return nil
		}

		if key == "" {
			h.handleBucketOperation(ctx, sw, requestWithCtx, bucketName)

			return nil
		}

		// Requester-Pays: object requests against a Requester-Pays bucket must
		// acknowledge charges via the x-amz-request-payer header.
		if !h.enforceRequesterPays(ctx, sw, requestWithCtx, bucketName) {
			return nil
		}

		h.handleObjectOperation(ctx, sw, requestWithCtx, bucketName, key)

		return nil
	}
}

// enforceBucketRegion checks whether the bucket lives in the request's signed
// region. Returns true if the request should continue. When the bucket exists
// elsewhere, it writes a 301 PermanentRedirect response and returns false.
//
// Exemptions:
//   - PUT-without-sub-resource (CreateBucket creates in the requested region;
//     a name collision returns BucketAlreadyOwnedByYou rather than 301).
//   - Buckets that don't exist yet — let the downstream op return NoSuchBucket
//     so error semantics match AWS.
func (h *S3Handler) enforceBucketRegion(
	ctx context.Context,
	w http.ResponseWriter,
	r *http.Request,
	bucketName, requestRegion string,
) bool {
	if h.postRegionDeferred(r) {
		return true
	}

	return h.redirectWrongRegion(ctx, w, r, bucketName, requestRegion)
}

// postRegionDeferred reports whether r is a form POST whose credentials are
// checked in handlePostObject, which then runs the region check itself.
func (h *S3Handler) postRegionDeferred(r *http.Request) bool {
	return h.creds.Enabled() && h.defersCredentialCheck(r)
}

func (h *S3Handler) redirectWrongRegion(
	ctx context.Context,
	w http.ResponseWriter,
	r *http.Request,
	bucketName, requestRegion string,
) bool {
	if requestRegion == "" {
		return true
	}

	br, ok := h.Backend.(interface{ BucketRegion(string) string })
	if !ok {
		return true
	}

	bucketRegion := br.BucketRegion(bucketName)
	if bucketRegion == "" || bucketRegion == requestRegion {
		return true
	}

	// CreateBucket: PUT /bucket with no query sub-resource. Real S3 returns
	// BucketAlreadyOwnedByYou rather than 301 in this case; let the backend
	// handle it so the wire response matches.
	if isCreateBucketRequest(r) {
		return true
	}

	// 301 responses are cacheable by browsers by default (redirects are
	// heuristically "permanent"), and the browser HTTP cache is keyed on
	// method+URL, not the Authorization header. Without no-store, a client that
	// ever signs one request for the wrong region gets this redirect cached and
	// keeps replaying it forever, even after later requests are signed correctly.
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Amz-Bucket-Region", bucketRegion)
	httputils.WriteS3ErrorResponse(ctx, w, r, ErrorResponse{
		Code: "PermanentRedirect",
		Message: xmlappend.Text(
			"The bucket is in this region: " + bucketRegion + ". Please use this region to retry the request.",
		),
	}, http.StatusMovedPermanently)

	return false
}

// Name returns the service identifier.
func (h *S3Handler) Name() string {
	return "S3"
}

// handleRootRequest dispatches requests whose path resolved to an empty
// bucket name: ListBuckets or ListDirectoryBuckets. WriteGetObjectResponse is
// intercepted earlier in Handler, before bucket-name resolution -- see
// isWriteGetObjectResponseRequest.
// Pulled out of Handler so its cognitive complexity stays below the linter
// cap.
func (h *S3Handler) handleRootRequest(
	ctx context.Context,
	sw http.ResponseWriter,
	r *http.Request,
) {
	if r.Method != http.MethodGet {
		WriteError(ctx, sw, r, ErrMethodNotAllowed)

		return
	}

	if isListDirectoryBucketsRequest(r) {
		h.handleListDirectoryBuckets(ctx, sw, r)

		return
	}

	h.listBuckets(ctx, sw, r)
}

// isCreateBucketRequest reports whether a PUT /bucket (no key, no sub-resource)
// targets CreateBucket. We use this to exempt CreateBucket from the
// cross-region 301 enforcement because a name collision there should yield
// BucketAlreadyOwnedByYou rather than a redirect.
func isCreateBucketRequest(r *http.Request) bool {
	if r.Method != http.MethodPut || r.URL.RawQuery != "" || r.URL.Path == "" {
		return false
	}

	trimmed := strings.TrimPrefix(r.URL.Path, "/")
	idx := strings.IndexByte(trimmed, '/')

	return idx == -1 || idx == len(trimmed)-1
}

// RouteMatcher returns a matcher that accepts all S3 requests (catch-all).
// With priority-based routing, S3 is matched last due to low priority.
// Excludes API endpoints and dashboard routes which take precedence.
func (h *S3Handler) RouteMatcher() service.Matcher {
	return func(c *echo.Context) bool {
		path := c.Request().URL.Path
		// Exclude API, dashboard, and internal Gopherstack endpoints so they
		// fall through to Echo's registered routes.
		// Matches /api/, /metrics/, /dashboard/ but NOT /api, /metrics, /dashboard
		// which could be valid bucket names.
		if strings.HasPrefix(path, "/api/") || strings.HasPrefix(path, "/metrics/") ||
			strings.HasPrefix(path, "/dashboard/") || strings.HasPrefix(path, "/_gopherstack/") ||
			strings.HasPrefix(path, "/_localstack/") || strings.HasPrefix(path, "/_aws/") ||
			path == "/favicon.ico" || path == "/robots.txt" {
			return false
		}
		// Accept all other requests - priority ensures we're evaluated last
		return true
	}
}

// MatchPriority returns the priority for the S3 matcher.
// Catch-all matchers have the lowest priority (0), ensuring other services match first.
func (h *S3Handler) MatchPriority() int {
	return service.PriorityCatchAll
}

// ExtractOperation returns the current S3 operation from context.
func (h *S3Handler) ExtractOperation(c *echo.Context) string {
	ctx := c.Request().Context()
	if m, ok := ctx.Value(s3Key).(*s3Metrics); ok {
		return m.operation
	}

	return "Unknown"
}

// ExtractResource returns the bucket name for this request.
func (h *S3Handler) ExtractResource(c *echo.Context) string {
	bucketName, _, err := h.parseBucketAndKey(c.Request())
	if err != nil {
		return ""
	}

	return bucketName
}

// resolveBucketAndKey extracts the bucket name and object key from the request.
// It supports both path-style (/bucket/key) and virtual-hosted-style (bucket.host/key).
// Returns (bucket, key, true) on success, or ("", "", false) when an error response
// has already been written.
func (h *S3Handler) resolveBucketAndKey(
	ctx context.Context,
	w http.ResponseWriter,
	r *http.Request,
) (string, string, bool) {
	bucket, key, err := h.parseBucketAndKey(r)
	if err != nil {
		WriteError(ctx, w, r, err)

		return "", "", false
	}

	return bucket, key, true
}

// parseBucketAndKey is the side-effect-free half of resolveBucketAndKey.
func (h *S3Handler) parseBucketAndKey(r *http.Request) (string, string, error) {
	path := strings.TrimPrefix(r.URL.Path, "/")
	firstSeg, rest, hasRest := strings.Cut(path, "/")

	// Try virtual-hosted-style first: bucket name as subdomain in Host header.
	if vhBucket := h.extractVirtualHostedBucketName(r); vhBucket != "" {
		if path != "" && !IsValidObjectKey(path) {
			return "", "", ErrInvalidArgument
		}

		return vhBucket, path, nil
	}

	// Fall back to path-style (/bucket/key).
	bucket, key := "", ""
	if path != "" && path != "/" {
		bucket = firstSeg
		if !IsValidBucketName(bucket) && !isObjectLambdaAliasRead(r, bucket) {
			return "", "", ErrInvalidBucketName
		}

		if hasRest {
			key = rest
			if key != "" && !IsValidObjectKey(key) {
				return "", "", ErrInvalidArgument
			}
		}
	}

	return bucket, key, nil
}

// extractVirtualHostedBucketName returns the bucket name from the Host header
// when using virtual-hosted-style URLs (e.g. my-bucket.localhost:8080).
// Returns "" when Endpoint is not configured or the Host does not match.
func (h *S3Handler) extractVirtualHostedBucketName(r *http.Request) string {
	if b := awsVirtualHostBucket(r.Host); b != "" {
		return b
	}

	if h.Endpoint == "" {
		return ""
	}

	reqHost := r.Host
	if reqHost == "" {
		return ""
	}

	// Normalise both sides: strip ports before comparing.
	baseHost := h.Endpoint
	if stripped, _, err := net.SplitHostPort(baseHost); err == nil {
		baseHost = stripped
	}

	reqHostNoPort := reqHost
	if stripped, _, err := net.SplitHostPort(reqHost); err == nil {
		reqHostNoPort = stripped
	}

	// Request Host must end with ".<baseHost>".
	suffix := "." + baseHost
	if !strings.HasSuffix(reqHostNoPort, suffix) {
		return ""
	}

	// candidate is everything before ".<baseHost>" (e.g. "bucket.s3.us-east-1")
	candidate := reqHostNoPort[:len(reqHostNoPort)-len(suffix)]

	// Some SDKs use <bucket>.s3.<region> or <bucket>.s3
	// We want to extract just <bucket>.
	parts := strings.Split(candidate, ".")
	if len(parts) > 1 {
		if bucket := findBucketInParts(parts); bucket != "" {
			return bucket
		}
	}

	if IsValidBucketName(candidate) {
		return candidate
	}

	return ""
}

// findBucketInParts scans parts for an "s3" or "s3-*" segment and returns the
// bucket name formed by joining everything before that segment. Returns an
// empty string if no s3 segment is found or the resulting name is invalid.
func findBucketInParts(parts []string) string {
	for i, p := range parts {
		if p == "s3" || strings.HasPrefix(p, "s3-") {
			bucket := strings.Join(parts[:i], ".")
			if IsValidBucketName(bucket) {
				return bucket
			}

			return ""
		}
	}

	return ""
}

// Methods moved to bucket_ops.go and object_ops.go

// listObjectsV2 is in handler_list_v2.go

// parseRange parses a "bytes=X-Y" Range header and returns clamped [start, end] indices.

// Purge removes resources created before the given cutoff time.
func (h *S3Handler) Purge(ctx context.Context, cutoff time.Time) {
	if b, ok := h.Backend.(*InMemoryBackend); ok {
		b.Purge(ctx, cutoff)
	}
}

// Reset clears all in-memory state from the backend. It is used by the
// POST /_gopherstack/reset endpoint for CI pipelines and rapid local development.
func (h *S3Handler) Reset() {
	if h.creds != nil {
		h.creds.Reset()
	}

	if b, ok := h.Backend.(*InMemoryBackend); ok {
		b.Reset()
	}
}
