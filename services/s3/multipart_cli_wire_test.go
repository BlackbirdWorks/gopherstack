package s3_test

import (
	"encoding/xml"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/s3"
)

func TestCompleteMultipartUpload_CLIWireShape(t *testing.T) {
	t.Parallel()

	tests := []struct {
		etag     func(string) string
		name     string
		wantCode int
	}{
		{name: "unquoted", etag: func(e string) string { return strings.Trim(e, `"`) }, wantCode: http.StatusOK},
		{name: "quoted", etag: func(e string) string { return e }, wantCode: http.StatusOK},
		{
			name:     "wrong",
			etag:     func(string) string { return strings.Repeat("0", 32) },
			wantCode: http.StatusBadRequest,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			handler, _ := newTestHandler(t)
			require.Equal(t, http.StatusOK, doRequest(handler, http.MethodPut, "/cli-bkt", nil, nil).Code)

			rec := doRequest(handler, http.MethodPost, "/cli-bkt/big.bin?uploads", nil, map[string]string{
				"X-Amz-Checksum-Algorithm": "CRC64NVME",
				"X-Amz-Content-Sha256":     "UNSIGNED-PAYLOAD",
			})
			require.Equal(t, http.StatusOK, rec.Code)

			var created struct {
				UploadID string `xml:"UploadId"`
			}
			require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), &created))

			payload := "0123456789"
			framed := fmt.Sprintf(
				"%x\r\n%s\r\n0\r\nx-amz-checksum-crc64nvme:%s\r\n\r\n",
				len(payload), payload, s3.CalculateCRC64NVME([]byte(payload)),
			)
			rec = doRequest(handler, http.MethodPut,
				"/cli-bkt/big.bin?partNumber=1&uploadId="+created.UploadID, strings.NewReader(framed),
				map[string]string{
					"Content-Encoding":             "aws-chunked",
					"X-Amz-Trailer":                "x-amz-checksum-crc64nvme",
					"X-Amz-Decoded-Content-Length": strconv.Itoa(len(payload)),
					"X-Amz-Content-Sha256":         "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
				})
			require.Equal(t, http.StatusOK, rec.Code)

			complete := `<?xml version="1.0" encoding="UTF-8"?>
<CompleteMultipartUpload xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
    <Part>
        <ETag>` + tt.etag(rec.Header().Get("ETag")) + `</ETag>
         <PartNumber>1</PartNumber>
         <ChecksumCRC64NVME>` + s3.CalculateCRC64NVME([]byte(payload)) + `</ChecksumCRC64NVME>
    </Part>
</CompleteMultipartUpload>`
			rec = doRequest(handler, http.MethodPost, "/cli-bkt/big.bin?uploadId="+created.UploadID,
				strings.NewReader(complete), map[string]string{"X-Amz-Content-Sha256": "UNSIGNED-PAYLOAD"})
			assert.Equal(t, tt.wantCode, rec.Code, rec.Body.String())
		})
	}
}
