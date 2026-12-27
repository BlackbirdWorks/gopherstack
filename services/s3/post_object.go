package s3

import (
	"bytes"
	"context"
	"encoding/xml"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/blackbirdworks/gopherstack/pkgs/ptrconv"
	"github.com/blackbirdworks/gopherstack/pkgs/xmlappend"
)

// handlePostObject implements browser-style POST form-data uploads to S3: the
// "presigned POST" flow (POST /bucket, Content-Type: multipart/form-data) used
// by uppy, aws-amplify Storage.put, etc.
//
// Wire format: any number of field-name/value pairs followed by a 'file' part
// (must be last). 'key' supports the literal '${filename}' placeholder.
// 'Content-Type'/'Cache-Control'/'Content-Disposition' flow into stored object
// metadata; 'x-amz-meta-*' becomes user-metadata; 'success_action_status'
// overrides the default 204; 'success_action_redirect' returns 303 with Location.
//
// The policy's conditions are always enforced when a policy field is present. The
// signature is verified only when signature validation is on (see authenticatePost).
func (h *S3Handler) handlePostObject(
	ctx context.Context,
	w http.ResponseWriter,
	r *http.Request,
	bucketName string,
) {
	h.setOperation(ctx, "PostObject")

	mediaType, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || !strings.HasPrefix(mediaType, "multipart/") {
		WriteError(ctx, w, r, ErrInvalidArgument)

		return
	}

	boundary := params["boundary"]
	if boundary == "" {
		WriteError(ctx, w, r, ErrInvalidArgument)

		return
	}

	fields, fileName, fileBody, parseErr := parsePostFormUpload(r.Body, boundary)
	if parseErr != nil {
		if h.creds.Enabled() {
			parseErr = ErrAccessDenied
		}

		WriteError(ctx, w, r, parseErr)

		return
	}

	ctx, ok := h.authenticatePost(ctx, w, r, fields)
	if !ok {
		return
	}

	if h.postRegionDeferred(r) {
		region, _ := ctx.Value(regionContextKey{}).(string)
		if !h.redirectWrongRegion(ctx, w, r, bucketName, region) {
			return
		}
	}

	key := fields["key"]
	if key == "" {
		WriteError(ctx, w, r, ErrInvalidArgument)

		return
	}
	// AWS expands ${filename} to the uploaded part's filename.
	if fileName != "" {
		key = strings.ReplaceAll(key, "${filename}", fileName)
	}

	if !h.authorizePost(ctx, w, r, bucketName, key, fields, int64(len(fileBody))) {
		return
	}

	put, buildErr := buildPostPutInput(bucketName, key, fileBody, fields)
	if buildErr != nil {
		WriteError(ctx, w, r, buildErr)

		return
	}

	// Presigned POST forms carry SSE parameters as form fields rather than
	// headers (x-amz-server-side-encryption / -aws-kms-key-id) — same wire
	// concept as PutObject's headers, so route it through the same sseKey
	// context value the backend already reads during PutObject.
	sse := sseInfoFromPostFields(fields)
	ctx = context.WithValue(ctx, sseKey, sse)

	ver, putErr := h.Backend.PutObject(ctx, put)
	if putErr != nil {
		WriteError(ctx, w, r, putErr)

		return
	}

	setSSEResponseHeaders(w, sse)
	h.dispatchPostObjectNotification(ctx, bucketName, key, aws.ToString(ver.ETag), len(fileBody))

	writePostObjectResponse(w, r, bucketName, key, ver.ETag, fields)
}

// sseInfoFromPostFields builds an sseInfo from a POST form's SSE-related
// fields. Presigned POST forms don't support SSE-C (there's no channel for a
// customer key on a form the browser submits without a signed request), so
// only the SSE-S3/SSE-KMS fields are read — matching the fields real S3's
// POST policy grammar documents: x-amz-server-side-encryption and
// x-amz-server-side-encryption-aws-kms-key-id.
func sseInfoFromPostFields(fields map[string]string) sseInfo {
	return sseInfo{
		Algorithm: fields["x-amz-server-side-encryption"],
		KMSKeyID:  fields["x-amz-server-side-encryption-aws-kms-key-id"],
	}
}

// buildPostPutInput constructs the PutObjectInput for a POST form upload from
// the parsed form fields, validating any x-amz-tagging value.
func buildPostPutInput(
	bucketName, key string,
	fileBody []byte,
	fields map[string]string,
) (*s3.PutObjectInput, error) {
	objContentType := fields["Content-Type"]
	if objContentType == "" {
		objContentType = "binary/octet-stream"
	}

	userMeta := map[string]string{}
	for k, v := range fields {
		if lk := strings.ToLower(k); strings.HasPrefix(lk, "x-amz-meta-") {
			userMeta[strings.TrimPrefix(lk, "x-amz-meta-")] = v
		}
	}

	put := &s3.PutObjectInput{
		Bucket:             aws.String(bucketName),
		Key:                aws.String(key),
		Body:               bytes.NewReader(fileBody),
		ContentType:        aws.String(objContentType),
		ContentDisposition: ptrconv.NilIfEmpty(fields["Content-Disposition"]),
		ContentEncoding:    ptrconv.NilIfEmpty(fields["Content-Encoding"]),
		CacheControl:       ptrconv.NilIfEmpty(fields["Cache-Control"]),
		ContentLanguage:    ptrconv.NilIfEmpty(fields["Content-Language"]),
		StorageClass:       types.StorageClass(fields["x-amz-storage-class"]),
		Metadata:           userMeta,
	}

	if v := fields["x-amz-tagging"]; v != "" {
		if tagErr := validateTaggingHeader(v); tagErr != nil {
			return nil, tagErr
		}
		put.Tagging = aws.String(v)
	}

	applyPostChecksumFields(put, fields)

	return put, nil
}

// applyPostChecksumFields wires the POST form's x-amz-checksum-algorithm (and,
// if supplied, the matching per-algorithm value field such as
// x-amz-checksum-crc32) onto put — the same checksum fields PutObject reads
// from headers, just sourced from form fields instead. Mirrors
// extractAlgoAndChecksums/extractCRC64NVMEChecksum's header-based logic.
func applyPostChecksumFields(put *s3.PutObjectInput, fields map[string]string) {
	algo := strings.ToUpper(fields["x-amz-checksum-algorithm"])
	if algo == "" {
		return
	}

	put.ChecksumAlgorithm = types.ChecksumAlgorithm(algo)

	crc32p, crc32cp, sha1p, sha256p := extractChecksumValuesFromFields(fields, algo)
	put.ChecksumCRC32 = crc32p
	put.ChecksumCRC32C = crc32cp
	put.ChecksumSHA1 = sha1p
	put.ChecksumSHA256 = sha256p

	switch algo {
	case ChecksumCRC64NVME:
		put.ChecksumCRC64NVME = ptrconv.NilIfEmpty(fields["x-amz-checksum-crc64nvme"])
	case ChecksumMD5:
		put.ChecksumMD5 = ptrconv.NilIfEmpty(fields["x-amz-checksum-md5"])
	case ChecksumSHA512:
		put.ChecksumSHA512 = ptrconv.NilIfEmpty(fields["x-amz-checksum-sha512"])
	case ChecksumXXHASH64:
		put.ChecksumXXHASH64 = ptrconv.NilIfEmpty(fields["x-amz-checksum-xxhash64"])
	case ChecksumXXHASH3:
		put.ChecksumXXHASH3 = ptrconv.NilIfEmpty(fields["x-amz-checksum-xxhash3"])
	case ChecksumXXHASH128:
		put.ChecksumXXHASH128 = ptrconv.NilIfEmpty(fields["x-amz-checksum-xxhash128"])
	}
}

// dispatchPostObjectNotification fires an ObjectCreated event for a POST upload
// when the bucket has a notification configuration.
func (h *S3Handler) dispatchPostObjectNotification(
	ctx context.Context,
	bucketName, key, etag string,
	size int,
) {
	if h.notifier == nil {
		return
	}

	notifXML, ncErr := h.Backend.GetBucketNotificationConfiguration(ctx, bucketName)
	if ncErr != nil || notifXML == "" {
		return
	}

	go h.notifier.DispatchObjectPosted(
		h.notificationLinkedContext(ctx), bucketName, key, etag, int64(size), notifXML,
	)
}

// parsePostFormUpload reads a multipart/form-data body and returns the
// non-file form fields, the uploaded filename (or "" if absent), and the file
// bytes. AWS requires 'file' to be last in the form; we tolerate any order.
func parsePostFormUpload(
	body io.ReadCloser, boundary string,
) (map[string]string, string, []byte, error) {
	defer body.Close()

	fields := map[string]string{}
	var fileName string
	var fileBody []byte

	mr := multipart.NewReader(body, boundary)
	for {
		part, err := mr.NextPart()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, "", nil, ErrInvalidArgument
		}

		if part.FormName() == "file" {
			fileName = part.FileName()
			content, readErr := io.ReadAll(part)
			_ = part.Close()
			if readErr != nil {
				return nil, "", nil, ErrInvalidArgument
			}
			fileBody = content

			continue
		}

		content, readErr := io.ReadAll(part)
		_ = part.Close()
		if readErr != nil {
			return nil, "", nil, ErrInvalidArgument
		}
		fields[part.FormName()] = string(content)
	}

	if fileBody == nil {
		return nil, "", nil, ErrInvalidArgument
	}

	return fields, fileName, fileBody, nil
}

// writePostObjectResponse honours the success_action_redirect /
// success_action_status form fields exactly as AWS does. Default is 204.
func writePostObjectResponse(
	w http.ResponseWriter, r *http.Request,
	bucketName, key string, etag *string, fields map[string]string,
) {
	if etag != nil {
		w.Header().Set("ETag", *etag)
	}

	if redirect := fields["success_action_redirect"]; redirect != "" {
		if u, err := url.Parse(redirect); err == nil {
			q := u.Query()
			q.Set("bucket", bucketName)
			q.Set("key", key)
			if etag != nil {
				q.Set("etag", strings.Trim(*etag, `"`))
			}
			u.RawQuery = q.Encode()
			w.Header().Set("Location", u.String())
			w.WriteHeader(http.StatusSeeOther)

			return
		}
	}

	status := http.StatusNoContent
	if s := fields["success_action_status"]; s != "" {
		if n, convErr := strconv.Atoi(s); convErr == nil {
			switch n {
			case http.StatusOK, http.StatusCreated, http.StatusNoContent:
				status = n
			}
		}
	}

	if status == http.StatusCreated {
		loc := "/" + bucketName + "/" + key
		w.Header().Set("Location", loc)
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusCreated)
		body := postObjectResponseXML(bucketName, key, etag, loc, r)
		_, _ = w.Write(body) //nolint:gosec // XML-escaped by encoding/xml, served as application/xml

		return
	}

	w.WriteHeader(status)
}

// postResponseXML is the <PostResponse> body S3 returns for a successful
// browser POST upload when success_action_status=201. Marshalling through
// encoding/xml (rather than string concatenation) XML-escapes bucket/key
// values, which may legally contain '&', '<' or '>'.
type postResponseXML struct {
	XMLName  xml.Name       `xml:"PostResponse"`
	Location xmlappend.Text `xml:"Location"`
	Bucket   string         `xml:"Bucket"`
	Key      xmlappend.Text `xml:"Key"`
	ETag     string         `xml:"ETag,omitempty"`
}

func postObjectResponseXML(
	bucketName, key string, etag *string, location string, r *http.Request,
) []byte {
	resp := postResponseXML{
		Location: xmlappend.Text("http://" + r.Host + location),
		Bucket:   bucketName,
		Key:      xmlappend.Text(key),
		ETag:     aws.ToString(etag),
	}

	out, err := xml.Marshal(resp)
	if err != nil {
		return nil
	}

	return append([]byte(xml.Header), out...)
}
