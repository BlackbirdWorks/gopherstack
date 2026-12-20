package s3

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/blackbirdworks/gopherstack/pkgs/ptrconv"
)

func (h *S3Handler) setCommonHeaders(w http.ResponseWriter, out objectCommonDetails) {
	if out.ETag != nil {
		w.Header().Set("ETag", *out.ETag)
	}

	if out.LastModified != nil {
		w.Header().Set("Last-Modified", out.LastModified.Format(http.TimeFormat))
	}

	if out.ExpiresString != nil {
		w.Header().Set("Expires", *out.ExpiresString)
	}

	h.setObjectLockHeaders(w, out)

	if out.ContentType != nil {
		w.Header().Set("Content-Type", *out.ContentType)
	} else {
		w.Header().Set("Content-Type", "application/octet-stream")
	}

	if out.ContentLength != nil {
		w.Header().Set("Content-Length", strconv.FormatInt(*out.ContentLength, 10))
	}

	for k, v := range out.Metadata {
		w.Header()["x-amz-meta-"+strings.ToLower(k)] = []string{v}
	}

	if out.VersionID != nil && *out.VersionID != NullVersion {
		w.Header().Set("X-Amz-Version-Id", *out.VersionID)
	}

	if out.TagCount != nil {
		w.Header().Set("X-Amz-Tagging-Count", strconv.FormatInt(int64(*out.TagCount), 10))
	}

	if out.Restore != nil {
		w.Header().Set("X-Amz-Restore", *out.Restore)
	}

	// Advertise byte-range support. AWS returns x-amz-storage-class for every
	// object EXCEPT those in the STANDARD class, for which the header is omitted
	// (see HeadObject/GetObject output docs) — so a blank or STANDARD class
	// produces no header here.
	w.Header().Set("Accept-Ranges", "bytes")
	if sc := out.StorageClass; sc != "" && sc != storageStandard {
		w.Header().Set("X-Amz-Storage-Class", sc)
	}

	h.setChecksumHeaders(w, out)
}

// setObjectLockHeaders writes GetObject/HeadObject's three object-lock response
// headers (s3@v1.111.0 deserializers.go:6969-6989 for GetObject,
// :8933-8952 for HeadObject): x-amz-object-lock-mode and
// x-amz-object-lock-legal-hold are plain enums; x-amz-object-lock-retain-until-date
// is ISO8601 (smithytime.ParseDateTime), matched here with time.RFC3339 (accepted
// by ParseDateTime's optional-fractional-seconds format, same convention already
// used by GetObjectRetention's XML body in object_ops_retention.go).
func (h *S3Handler) setObjectLockHeaders(w http.ResponseWriter, out objectCommonDetails) {
	if out.ObjectLockMode != "" {
		w.Header().Set("X-Amz-Object-Lock-Mode", out.ObjectLockMode)
	}

	if out.ObjectLockLegalHoldStatus != "" {
		w.Header().Set("X-Amz-Object-Lock-Legal-Hold", out.ObjectLockLegalHoldStatus)
	}

	if out.ObjectLockRetainUntilDate != nil {
		w.Header().Set("X-Amz-Object-Lock-Retain-Until-Date", out.ObjectLockRetainUntilDate.UTC().Format(time.RFC3339))
	}
}

func (h *S3Handler) setChecksumHeaders(w http.ResponseWriter, out objectCommonDetails) {
	var algo, val string

	switch {
	case out.ChecksumCRC32 != nil:
		algo, val = ChecksumCRC32, *out.ChecksumCRC32
	case out.ChecksumCRC32C != nil:
		algo, val = ChecksumCRC32C, *out.ChecksumCRC32C
	case out.ChecksumSHA1 != nil:
		algo, val = ChecksumSHA1, *out.ChecksumSHA1
	case out.ChecksumSHA256 != nil:
		algo, val = ChecksumSHA256, *out.ChecksumSHA256
	case out.ChecksumCRC64NVME != nil:
		algo, val = ChecksumCRC64NVME, *out.ChecksumCRC64NVME
	case out.ChecksumMD5 != nil:
		algo, val = ChecksumMD5, *out.ChecksumMD5
	case out.ChecksumSHA512 != nil:
		algo, val = ChecksumSHA512, *out.ChecksumSHA512
	case out.ChecksumXXHASH64 != nil:
		algo, val = ChecksumXXHASH64, *out.ChecksumXXHASH64
	case out.ChecksumXXHASH3 != nil:
		algo, val = ChecksumXXHASH3, *out.ChecksumXXHASH3
	case out.ChecksumXXHASH128 != nil:
		algo, val = ChecksumXXHASH128, *out.ChecksumXXHASH128
	}

	if algo != "" {
		w.Header().Set("X-Amz-Checksum-"+algo, val)
		w.Header().Set("X-Amz-Checksum-Algorithm", algo)
		if out.ChecksumType != "" {
			w.Header().Set("X-Amz-Checksum-Type", out.ChecksumType)
		}
	}
}

// setSSEHeaders writes SSE response headers based on stored object SSE info.
// validateSSECOnRead checks that a GET/HEAD request includes the required SSE-C
// headers when the stored object uses SSE-C, and that the supplied key-MD5 matches.
func validateSSECOnRead(r *http.Request, storedAlg, storedKeyMD5 string) error {
	return validateSSECHeadersMatch(
		r.Header.Get(headerSSECAlgorithm), r.Header.Get(headerSSECKeyMD5), storedAlg, storedKeyMD5,
	)
}

// validateCopySourceSSECOnRead is validateSSECOnRead's counterpart for
// CopyObject/UploadPartCopy: it checks the copy-source-prefixed SSE-C headers
// (x-amz-copy-source-server-side-encryption-customer-*) against the source
// object's stored SSE-C state, instead of the plain (destination) SSE-C
// headers that validateSSECOnRead checks.
func validateCopySourceSSECOnRead(r *http.Request, storedAlg, storedKeyMD5 string) error {
	return validateSSECHeadersMatch(
		r.Header.Get(headerCopySourceSSECAlgorithm), r.Header.Get(headerCopySourceSSECKeyMD5),
		storedAlg, storedKeyMD5,
	)
}

// validateSSECHeadersMatch is the shared check behind validateSSECOnRead and
// validateCopySourceSSECOnRead: when the stored object used SSE-C
// (storedAlg != ""), the caller must have supplied a matching algorithm and
// key-MD5, or the request is rejected exactly like real S3 does — with 400
// InvalidRequest when the headers are missing entirely, or 400 BadDigest
// when a key-MD5 is supplied but doesn't match what the object was
// encrypted with.
func validateSSECHeadersMatch(suppliedAlg, suppliedMD5, storedAlg, storedKeyMD5 string) error {
	if storedAlg == "" {
		return nil
	}

	if suppliedAlg == "" || suppliedMD5 == "" {
		return ErrSSECRequired
	}

	if storedKeyMD5 != "" && suppliedMD5 != storedKeyMD5 {
		return ErrBadChecksum
	}

	return nil
}

func setSSEHeaders(w http.ResponseWriter, out objectCommonDetails) {
	if out.SSEAlgorithm != "" {
		w.Header().Set(headerSSEAlgorithm, out.SSEAlgorithm)
	}

	if out.SSEKMSKeyID != "" {
		w.Header().Set(headerSSEKMSKeyID, out.SSEKMSKeyID)
	}

	if out.SSECAlgorithm != "" {
		w.Header().Set(headerSSECAlgorithm, out.SSECAlgorithm)
	}

	if out.SSECKeyMD5 != "" {
		w.Header().Set(headerSSECKeyMD5, out.SSECKeyMD5)
	}
}

func extractChecksumPointers(h http.Header, algo string) (*string, *string, *string, *string) {
	return extractChecksumValues(h.Get, algo)
}

// extractChecksumValuesFromFields is extractChecksumPointers' counterpart for
// PostObject, whose checksum values arrive as multipart/form-data field
// values (e.g. "x-amz-checksum-crc32") rather than HTTP headers.
func extractChecksumValuesFromFields(
	fields map[string]string, algo string,
) (*string, *string, *string, *string) {
	return extractChecksumValues(func(name string) string {
		return fields[strings.ToLower(name)]
	}, algo)
}

// extractChecksumValues looks up the per-algorithm checksum value via get
// (either an http.Header.Get or a form-field-map lookup) and returns it in
// the pointer slot matching algo, mirroring the field layout PutObjectInput
// uses (ChecksumCRC32/CRC32C/SHA1/SHA256 — CRC64NVME is handled separately
// via extractCRC64NVMEChecksum since it predates this abstraction).
func extractChecksumValues(get func(string) string, algo string) (*string, *string, *string, *string) {
	if algo == "" {
		return nil, nil, nil, nil
	}

	headerName := "X-Amz-Checksum-" + strings.ToLower(algo)
	checksum := get(headerName)

	if checksum == "" {
		return nil, nil, nil, nil
	}

	switch algo {
	case ChecksumCRC32:
		return aws.String(checksum), nil, nil, nil
	case ChecksumCRC32C:
		return nil, aws.String(checksum), nil, nil
	case ChecksumSHA1:
		return nil, nil, aws.String(checksum), nil
	case ChecksumSHA256:
		return nil, nil, nil, aws.String(checksum)
	default:
		// CRC64NVME and future algorithms: not mapped to individual pointer fields.
		return nil, nil, nil, nil
	}
}

// extraChecksums holds the checksum values PutObjectInput carries outside the
// CRC32/CRC32C/SHA1/SHA256 quartet.
type extraChecksums struct {
	crc64nvme, md5, sha512, xxhash64, xxhash3, xxhash128 *string
}

func extractExtraChecksums(r *http.Request) extraChecksums {
	return extraChecksums{
		crc64nvme: extractCRC64NVMEChecksum(r),
		md5:       extractMD5Checksum(r),
		sha512:    extractSHA512Checksum(r),
		xxhash64:  extractXXHASH64Checksum(r),
		xxhash3:   extractXXHASH3Checksum(r),
		xxhash128: extractXXHASH128Checksum(r),
	}
}

// algoOrInferred returns algo, or the algorithm of the one extra checksum header
// supplied when the request named none.
func (e extraChecksums) algoOrInferred(algo string) string {
	switch {
	case algo != "":
		return algo
	case e.crc64nvme != nil:
		return ChecksumCRC64NVME
	case e.md5 != nil:
		return ChecksumMD5
	case e.sha512 != nil:
		return ChecksumSHA512
	case e.xxhash64 != nil:
		return ChecksumXXHASH64
	case e.xxhash3 != nil:
		return ChecksumXXHASH3
	case e.xxhash128 != nil:
		return ChecksumXXHASH128
	default:
		return ""
	}
}

// extractMD5Checksum reads the x-amz-checksum-md5 header if present.
func extractMD5Checksum(r *http.Request) *string {
	return ptrconv.NilIfEmpty(r.Header.Get("X-Amz-Checksum-Md5"))
}

// extractSHA512Checksum reads the x-amz-checksum-sha512 header if present.
func extractSHA512Checksum(r *http.Request) *string {
	return ptrconv.NilIfEmpty(r.Header.Get("X-Amz-Checksum-Sha512"))
}

// extractXXHASH64Checksum reads the x-amz-checksum-xxhash64 header if present.
func extractXXHASH64Checksum(r *http.Request) *string {
	return ptrconv.NilIfEmpty(r.Header.Get("X-Amz-Checksum-Xxhash64"))
}

// extractXXHASH3Checksum reads the x-amz-checksum-xxhash3 header if present.
func extractXXHASH3Checksum(r *http.Request) *string {
	return ptrconv.NilIfEmpty(r.Header.Get("X-Amz-Checksum-Xxhash3"))
}

// extractXXHASH128Checksum reads the x-amz-checksum-xxhash128 header if present.
func extractXXHASH128Checksum(r *http.Request) *string {
	return ptrconv.NilIfEmpty(r.Header.Get("X-Amz-Checksum-Xxhash128"))
}

// extractCRC64NVMEChecksum reads the x-amz-checksum-crc64nvme header if present.
func extractCRC64NVMEChecksum(r *http.Request) *string {
	// Use the canonical header name per Go's net/http canonicalization.
	v := r.Header.Get("X-Amz-Checksum-Crc64nvme")
	if v == "" {
		return nil
	}

	return aws.String(v)
}

// tagSetToQueryString converts a tag set to the URL query-string format used by
// PutObject's Tagging field (e.g., "key1=val1&key2=val2").
func tagSetToQueryString(tags []types.Tag) string {
	v := url.Values{}
	for _, t := range tags {
		v.Set(aws.ToString(t.Key), aws.ToString(t.Value))
	}

	return v.Encode()
}

func (h *S3Handler) handleChecksumMode(
	w http.ResponseWriter,
	ver *s3.GetObjectOutput,
	details objectCommonDetails,
) {
	algo, val := h.getStoredChecksum(details)
	if algo == "" {
		data, _ := io.ReadAll(ver.Body)
		ver.Body = io.NopCloser(bytes.NewReader(data))

		algo = ChecksumCRC32
		val = CalculateChecksum(data, algo)
	}

	w.Header().Set("X-Amz-Checksum-Algorithm", algo)
	w.Header().Set("X-Amz-Checksum-"+algo, val)
}

func (h *S3Handler) getStoredChecksum(out objectCommonDetails) (string, string) {
	switch {
	case out.ChecksumCRC32 != nil:
		return ChecksumCRC32, *out.ChecksumCRC32
	case out.ChecksumCRC32C != nil:
		return ChecksumCRC32C, *out.ChecksumCRC32C
	case out.ChecksumSHA1 != nil:
		return ChecksumSHA1, *out.ChecksumSHA1
	case out.ChecksumSHA256 != nil:
		return ChecksumSHA256, *out.ChecksumSHA256
	case out.ChecksumCRC64NVME != nil:
		return ChecksumCRC64NVME, *out.ChecksumCRC64NVME
	case out.ChecksumMD5 != nil:
		return ChecksumMD5, *out.ChecksumMD5
	case out.ChecksumSHA512 != nil:
		return ChecksumSHA512, *out.ChecksumSHA512
	case out.ChecksumXXHASH64 != nil:
		return ChecksumXXHASH64, *out.ChecksumXXHASH64
	case out.ChecksumXXHASH3 != nil:
		return ChecksumXXHASH3, *out.ChecksumXXHASH3
	case out.ChecksumXXHASH128 != nil:
		return ChecksumXXHASH128, *out.ChecksumXXHASH128
	default:
		return "", ""
	}
}

// parseExpiresHeader parses the request's Expires header (PutObject/CopyObject/
// CreateMultipartUpload) as an HTTP-date -- the same grammar
// smithytime.FormatHTTPDate writes it in (s3@v1.111.0 serializers.go:461,
// 1032, 8598) and http.TimeFormat parses back. A missing or malformed header
// returns nil (unset), never a zero time.Time, so a round trip through
// buildGetObjectOutput/buildHeadObjectOutput correctly omits the response
// header rather than emitting the Unix epoch.
func parseExpiresHeader(r *http.Request) *time.Time {
	return parseHTTPDateOrNil(r.Header.Get("Expires"))
}

// parseExpiresString is parseExpiresHeader's counterpart for a source
// object's already-stored ExpiresString (CopyObject's COPY metadata
// directive re-uses the source's Expires rather than re-parsing a request
// header). Returns nil when s is nil or empty.
func parseExpiresString(s *string) *time.Time {
	if s == nil {
		return nil
	}

	return parseHTTPDateOrNil(*s)
}

// parseHTTPDateOrNil parses an HTTP-date string, returning nil (not a zero
// time.Time) for an empty or malformed value.
func parseHTTPDateOrNil(v string) *time.Time {
	if v == "" {
		return nil
	}

	t, err := http.ParseTime(v)
	if err != nil {
		return nil
	}

	return &t
}

// setExpirationHeader evaluates lifecycle rules and sets the X-Amz-Expiration header.
func (h *S3Handler) setExpirationHeader(
	ctx context.Context,
	w http.ResponseWriter,
	bucketName, key string,
	lastModified *time.Time,
) {
	if h.janitor == nil {
		return
	}

	lcXML, lcErr := h.Backend.GetBucketLifecycleConfiguration(ctx, bucketName)
	if lcErr != nil || lcXML == "" {
		return
	}

	var objTags []types.Tag

	tagOut, tagErr := h.Backend.GetObjectTagging(ctx, &s3.GetObjectTaggingInput{
		Bucket: aws.String(bucketName),
		Key:    aws.String(key),
	})
	if tagErr == nil {
		objTags = tagOut.TagSet
	}

	if exp := h.janitor.GetExpirationHeader(lcXML, key, objTags, aws.ToTime(lastModified)); exp != "" {
		w.Header().Set("X-Amz-Expiration", exp)
	}
}

// handleUpdateObjectEncryption handles PUT /{bucket}/{key}?encryption (object-level).
// Updates the object's SSE algorithm and KMS key based on the
// x-amz-server-side-encryption headers.
func (h *S3Handler) handleUpdateObjectEncryption(
	ctx context.Context,
	w http.ResponseWriter,
	r *http.Request,
) {
	h.setOperation(ctx, "UpdateObjectEncryption")

	bucket, key, ok := h.resolveBucketAndKey(ctx, w, r)
	if !ok {
		return
	}
	if bucket == "" || key == "" {
		WriteError(ctx, w, r, ErrNoSuchKey)

		return
	}

	algo := r.Header.Get("X-Amz-Server-Side-Encryption")
	kmsKey := r.Header.Get("X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id")

	if err := h.Backend.UpdateObjectEncryption(ctx, bucket, key, algo, kmsKey); err != nil {
		WriteError(ctx, w, r, err)

		return
	}

	if algo != "" {
		w.Header().Set("X-Amz-Server-Side-Encryption", algo)
	}
	if kmsKey != "" {
		w.Header().Set("X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id", kmsKey)
	}

	w.WriteHeader(http.StatusOK)
}

// checksumHeaderCount is the number of headers checksumResponseHeaders returns.
const checksumHeaderCount = 12

// checksumResponseHeaders lists every checksum header setChecksumHeaders can emit.
func checksumResponseHeaders() []string {
	names := make([]string, 0, checksumHeaderCount)
	names = append(names, "X-Amz-Checksum-Algorithm", "X-Amz-Checksum-Type")

	for _, a := range []string{
		ChecksumCRC32, ChecksumCRC32C, ChecksumSHA1, ChecksumSHA256, ChecksumCRC64NVME, ChecksumMD5, ChecksumSHA512,
		ChecksumXXHASH64, ChecksumXXHASH3, ChecksumXXHASH128,
	} {
		names = append(names, "X-Amz-Checksum-"+a)
	}

	return names
}
