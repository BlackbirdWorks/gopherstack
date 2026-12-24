package s3

import (
	"bytes"
	"context"
	"net/http"
	"strconv"

	"github.com/blackbirdworks/gopherstack/pkgs/logger"
	"github.com/blackbirdworks/gopherstack/pkgs/xmlappend"
)

// Hand-encodes the List(Objects|ObjectsV2) XML body -- encoding/xml reflection
// was ~45% of ListObjectsV2's CPU. Must stay byte-identical to xml.Encoder.Encode of the xmlappend.Text-typed model.

// writeXMLElem writes tag containing s, always present (no omitempty).
func writeXMLElem(buf *bytes.Buffer, tag, s string) {
	buf.WriteByte('<')
	buf.WriteString(tag)
	buf.WriteByte('>')
	escapeXMLString(buf, s)
	buf.WriteString("</")
	buf.WriteString(tag)
	buf.WriteByte('>')
}

// writeXMLElemOmitEmpty writes tag only when s is non-empty, mirroring an
// `omitempty` struct tag on a string field.
func writeXMLElemOmitEmpty(buf *bytes.Buffer, tag, s string) {
	if s == "" {
		return
	}
	writeXMLElem(buf, tag, s)
}

func writeXMLInt(buf *bytes.Buffer, tag string, n int) {
	buf.WriteByte('<')
	buf.WriteString(tag)
	buf.WriteByte('>')
	buf.WriteString(strconv.Itoa(n))
	buf.WriteString("</")
	buf.WriteString(tag)
	buf.WriteByte('>')
}

func writeXMLInt64(buf *bytes.Buffer, tag string, n int64) {
	buf.WriteByte('<')
	buf.WriteString(tag)
	buf.WriteByte('>')
	buf.WriteString(strconv.FormatInt(n, 10))
	buf.WriteString("</")
	buf.WriteString(tag)
	buf.WriteByte('>')
}

func writeXMLBool(buf *bytes.Buffer, tag string, v bool) {
	buf.WriteByte('<')
	buf.WriteString(tag)
	buf.WriteByte('>')
	if v {
		buf.WriteString("true")
	} else {
		buf.WriteString("false")
	}
	buf.WriteString("</")
	buf.WriteString(tag)
	buf.WriteByte('>')
}

// escapeXMLString escapes s exactly as xmlappend.Text marshals, keeping the hand-written
// encoders byte-identical to reflection-based marshaling.
func escapeXMLString(buf *bytes.Buffer, s string) {
	buf.Write(xmlappend.AppendText(buf.AvailableBuffer(), s))
}

func writeOwnerXML(buf *bytes.Buffer, o *Owner) {
	if o == nil {
		return
	}
	buf.WriteString("<Owner>")
	writeXMLElem(buf, "ID", o.ID)
	writeXMLElem(buf, "DisplayName", o.DisplayName)
	buf.WriteString("</Owner>")
}

func writeObjectXML(buf *bytes.Buffer, o *ObjectXML) {
	buf.WriteString("<Contents>")
	writeOwnerXML(buf, o.Owner)
	if o.RestoreStatus != nil {
		buf.WriteString("<RestoreStatus>")
		writeXMLElemOmitEmpty(buf, "RestoreExpiryDate", o.RestoreStatus.RestoreExpiryDate)
		writeXMLBool(buf, "IsRestoreInProgress", o.RestoreStatus.IsRestoreInProgress)
		buf.WriteString("</RestoreStatus>")
	}
	writeXMLElem(buf, "Key", string(o.Key))
	writeXMLElem(buf, "LastModified", o.LastModified)
	writeXMLElem(buf, "ETag", o.ETag)
	writeXMLElem(buf, "StorageClass", o.StorageClass)
	writeXMLElemOmitEmpty(buf, "ChecksumAlgorithm", o.ChecksumAlgorithm)
	writeXMLInt64(buf, "Size", o.Size)
	buf.WriteString("</Contents>")
}

func writeCommonPrefixXML(buf *bytes.Buffer, cp *CommonPrefixXML) {
	buf.WriteString("<CommonPrefixes>")
	writeXMLElem(buf, "Prefix", string(cp.Prefix))
	buf.WriteString("</CommonPrefixes>")
}

// writeListBucketV2XML appends the ListObjectsV2 response body to buf. Field
// order and omitempty behavior mirror ListBucketV2Result's xml tags exactly.
func writeListBucketV2XML(buf *bytes.Buffer, r *ListBucketV2Result) {
	buf.WriteString("<ListBucketResult>")
	writeXMLElemOmitEmpty(buf, "StartAfter", string(r.StartAfter))
	writeXMLElem(buf, "Prefix", string(r.Prefix))
	writeXMLElemOmitEmpty(buf, "Delimiter", string(r.Delimiter))
	writeXMLElemOmitEmpty(buf, "ContinuationToken", string(r.ContinuationToken))
	writeXMLElemOmitEmpty(buf, "NextContinuationToken", string(r.NextContinuationToken))
	writeXMLElem(buf, "Name", r.Name)
	writeXMLElemOmitEmpty(buf, "EncodingType", r.EncodingType)
	for i := range r.Contents {
		writeObjectXML(buf, &r.Contents[i])
	}
	for i := range r.CommonPrefixes {
		writeCommonPrefixXML(buf, &r.CommonPrefixes[i])
	}
	writeXMLInt(buf, "KeyCount", r.KeyCount)
	writeXMLInt(buf, "MaxKeys", r.MaxKeys)
	writeXMLBool(buf, "IsTruncated", r.IsTruncated)
	buf.WriteString("</ListBucketResult>")
}

// writeListBucketXML appends the ListObjects (v1) response body to buf. Field
// order and omitempty behavior mirror ListBucketResult's xml tags exactly.
func writeListBucketXML(buf *bytes.Buffer, r *ListBucketResult) {
	buf.WriteString("<ListBucketResult>")
	writeXMLElem(buf, "Name", r.Name)
	writeXMLElem(buf, "Prefix", string(r.Prefix))
	writeXMLElemOmitEmpty(buf, "Delimiter", string(r.Delimiter))
	writeXMLElemOmitEmpty(buf, "Marker", string(r.Marker))
	writeXMLElemOmitEmpty(buf, "NextMarker", string(r.NextMarker))
	writeXMLElemOmitEmpty(buf, "EncodingType", r.EncodingType)
	for i := range r.Contents {
		writeObjectXML(buf, &r.Contents[i])
	}
	for i := range r.CommonPrefixes {
		writeCommonPrefixXML(buf, &r.CommonPrefixes[i])
	}
	writeXMLInt(buf, "MaxKeys", r.MaxKeys)
	writeXMLBool(buf, "IsTruncated", r.IsTruncated)
	buf.WriteString("</ListBucketResult>")
}

// growListBuffer pre-sizes buf for objs so large pages skip repeated doubling.
func growListBuffer(buf *bytes.Buffer, objs []ObjectXML) {
	const baseHint, perObjectHint = 512, 200

	n := baseHint
	for i := range objs {
		n += perObjectHint + len(objs[i].Key) + len(objs[i].ETag)
	}

	buf.Grow(n)
}

// writeListXMLResponse writes an already-encoded XML body (header + root
// element) with the same headers httputils.WriteXML sets.
func writeListXMLResponse(ctx context.Context, w http.ResponseWriter, code int, buf *bytes.Buffer) {
	w.Header().Set("Content-Type", "application/xml")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(code)
	if _, err := buf.WriteTo(w); err != nil {
		logger.Load(ctx).ErrorContext(ctx, "failed to write XML response", "error", err)
	}
}
