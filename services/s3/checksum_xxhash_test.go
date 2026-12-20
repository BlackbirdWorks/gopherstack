package s3_test

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk_s3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/cespare/xxhash/v2"
	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/zeebo/xxh3"

	"github.com/blackbirdworks/gopherstack/pkgs/service"
	"github.com/blackbirdworks/gopherstack/services/s3"
)

func xxDigest(algo string, data []byte) []byte {
	switch algo {
	case s3.ChecksumXXHASH64:
		h := xxhash.New()
		_, _ = h.Write(data)

		return h.Sum(nil)
	case s3.ChecksumXXHASH3:
		h := xxh3.New()
		_, _ = h.Write(data)

		return h.Sum(nil)
	default:
		h := xxh3.New128()
		_, _ = h.Write(data)

		return h.Sum(nil)
	}
}

func TestCalculateChecksumXXHash(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		algo string
		data string
		want string
	}{
		{name: "xxh64 empty", algo: "XXHASH64", data: "", want: "ef46db3751d8e999"},
		{name: "xxh3 empty", algo: "XXHASH3", data: "", want: "2d06800538d394c2"},
		{name: "xxh128 empty", algo: "XXHASH128", data: "", want: "99aa06d3014798d86001c324468d497f"},
		{name: "xxh64 abc", algo: "XXHASH64", data: "abc", want: "44bc2cf5ad770999"},
		{name: "xxh3 abc", algo: "XXHASH3", data: "abc", want: "78af5f94892f3950"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			raw, err := hex.DecodeString(tt.want)
			require.NoError(t, err)
			assert.Equal(t, base64.StdEncoding.EncodeToString(raw), s3.CalculateChecksum([]byte(tt.data), tt.algo))
		})
	}
}

func TestRealClient_PutObjectXXHashChecksum(t *testing.T) {
	t.Parallel()

	body := "xxhash-payload"
	bad := b64Sum(make([]byte, 8))

	tests := []struct {
		put     func(in *sdk_s3.PutObjectInput)
		get     func(h *sdk_s3.HeadObjectOutput) *string
		attrs   func(a *sdk_s3.GetObjectAttributesOutput) *string
		name    string
		algo    string
		wantErr string
	}{
		{
			name: "xxhash64", algo: s3.ChecksumXXHASH64,
			put: func(in *sdk_s3.PutObjectInput) {
				in.ChecksumXXHASH64 = aws.String(b64Sum(xxDigest(s3.ChecksumXXHASH64, []byte(body))))
			},
			get:   func(h *sdk_s3.HeadObjectOutput) *string { return h.ChecksumXXHASH64 },
			attrs: func(a *sdk_s3.GetObjectAttributesOutput) *string { return a.Checksum.ChecksumXXHASH64 },
		},
		{
			name: "xxhash3", algo: s3.ChecksumXXHASH3,
			put: func(in *sdk_s3.PutObjectInput) {
				in.ChecksumXXHASH3 = aws.String(b64Sum(xxDigest(s3.ChecksumXXHASH3, []byte(body))))
			},
			get:   func(h *sdk_s3.HeadObjectOutput) *string { return h.ChecksumXXHASH3 },
			attrs: func(a *sdk_s3.GetObjectAttributesOutput) *string { return a.Checksum.ChecksumXXHASH3 },
		},
		{
			name: "xxhash128", algo: s3.ChecksumXXHASH128,
			put: func(in *sdk_s3.PutObjectInput) {
				in.ChecksumXXHASH128 = aws.String(b64Sum(xxDigest(s3.ChecksumXXHASH128, []byte(body))))
			},
			get:   func(h *sdk_s3.HeadObjectOutput) *string { return h.ChecksumXXHASH128 },
			attrs: func(a *sdk_s3.GetObjectAttributesOutput) *string { return a.Checksum.ChecksumXXHASH128 },
		},
		{
			name: "xxhash64 mismatch", algo: s3.ChecksumXXHASH64, wantErr: "BadDigest",
			put: func(in *sdk_s3.PutObjectInput) { in.ChecksumXXHASH64 = aws.String(bad) },
		},
		{
			name: "xxhash128 mismatch", algo: s3.ChecksumXXHASH128, wantErr: "BadDigest",
			put: func(in *sdk_s3.PutObjectInput) { in.ChecksumXXHASH128 = aws.String(bad) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := newRealS3ClientTest(t)
			bucket := "xxhash-bucket"

			_, err := client.CreateBucket(t.Context(), &sdk_s3.CreateBucketInput{Bucket: aws.String(bucket)})
			require.NoError(t, err)

			in := &sdk_s3.PutObjectInput{
				Bucket: aws.String(bucket), Key: aws.String("k"), Body: strings.NewReader(body),
			}
			tt.put(in)

			_, err = client.PutObject(t.Context(), in)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)

			want := b64Sum(xxDigest(tt.algo, []byte(body)))

			head, err := client.HeadObject(t.Context(), &sdk_s3.HeadObjectInput{
				Bucket: aws.String(bucket), Key: aws.String("k"), ChecksumMode: types.ChecksumModeEnabled,
			})
			require.NoError(t, err)
			assert.Equal(t, want, aws.ToString(tt.get(head)))

			get, err := client.GetObject(t.Context(), &sdk_s3.GetObjectInput{
				Bucket: aws.String(bucket), Key: aws.String("k"), ChecksumMode: types.ChecksumModeEnabled,
			})
			require.NoError(t, err)
			_ = get.Body.Close()
			assert.Equal(t, want, aws.ToString(tt.get(&sdk_s3.HeadObjectOutput{
				ChecksumXXHASH64: get.ChecksumXXHASH64, ChecksumXXHASH3: get.ChecksumXXHASH3,
				ChecksumXXHASH128: get.ChecksumXXHASH128,
			})))

			attrs, err := client.GetObjectAttributes(t.Context(), &sdk_s3.GetObjectAttributesInput{
				Bucket: aws.String(bucket), Key: aws.String("k"),
				ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesChecksum},
			})
			require.NoError(t, err)
			require.NotNil(t, attrs.Checksum)
			assert.Equal(t, want, aws.ToString(tt.attrs(attrs)))
		})
	}
}

func TestRealClient_XXHashMultipartAndCopy(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		algo types.ChecksumAlgorithm
	}{
		{name: "xxhash64", algo: types.ChecksumAlgorithmXxhash64},
		{name: "xxhash3", algo: types.ChecksumAlgorithmXxhash3},
		{name: "xxhash128", algo: types.ChecksumAlgorithmXxhash128},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := newRealS3ClientTest(t)
			ctx := t.Context()
			name := string(tt.algo)

			_, err := client.CreateBucket(ctx, &sdk_s3.CreateBucketInput{Bucket: aws.String("mp-bucket")})
			require.NoError(t, err)

			mpu, err := client.CreateMultipartUpload(ctx, &sdk_s3.CreateMultipartUploadInput{
				Bucket: aws.String("mp-bucket"), Key: aws.String("big"), ChecksumAlgorithm: tt.algo,
			})
			require.NoError(t, err)

			parts := [][]byte{[]byte("part-one-data"), []byte("part-two-data")}
			completed := make([]types.CompletedPart, 0, len(parts))
			concat := make([]byte, 0, 32)

			for i, p := range parts {
				sum := b64Sum(xxDigest(name, p))
				in := &sdk_s3.UploadPartInput{
					Bucket: aws.String("mp-bucket"), Key: aws.String("big"), UploadId: mpu.UploadId,
					PartNumber: aws.Int32(int32(i + 1)), Body: bytes.NewReader(p),
				}
				setUploadPartXX(in, name, sum)

				out, upErr := client.UploadPart(ctx, in)
				require.NoError(t, upErr)

				cp := types.CompletedPart{ETag: out.ETag, PartNumber: aws.Int32(int32(i + 1))}
				setCompletedPartXX(&cp, name, sum)
				completed = append(completed, cp)
				concat = append(concat, xxDigest(name, p)...)
			}

			bad := &sdk_s3.UploadPartInput{
				Bucket: aws.String("mp-bucket"), Key: aws.String("big"), UploadId: mpu.UploadId,
				PartNumber: aws.Int32(3), Body: bytes.NewReader([]byte("x")),
			}
			setUploadPartXX(bad, name, b64Sum(make([]byte, 8)))
			_, err = client.UploadPart(ctx, bad)
			require.ErrorContains(t, err, "BadDigest")

			listed, err := client.ListParts(ctx, &sdk_s3.ListPartsInput{
				Bucket: aws.String("mp-bucket"), Key: aws.String("big"), UploadId: mpu.UploadId,
			})
			require.NoError(t, err)
			require.Len(t, listed.Parts, len(parts))

			for i, p := range listed.Parts {
				assert.Equal(t, b64Sum(xxDigest(name, parts[i])), aws.ToString(map[string]*string{
					"XXHASH64": p.ChecksumXXHASH64, "XXHASH3": p.ChecksumXXHASH3, "XXHASH128": p.ChecksumXXHASH128,
				}[name]))
			}

			done, err := client.CompleteMultipartUpload(ctx, &sdk_s3.CompleteMultipartUploadInput{
				Bucket: aws.String("mp-bucket"), Key: aws.String("big"), UploadId: mpu.UploadId,
				MultipartUpload: &types.CompletedMultipartUpload{Parts: completed},
			})
			require.NoError(t, err)

			wantObj := b64Sum(xxDigest(name, concat)) + "-2"
			got := map[string]*string{
				"XXHASH64": done.ChecksumXXHASH64, "XXHASH3": done.ChecksumXXHASH3, "XXHASH128": done.ChecksumXXHASH128,
			}[name]
			assert.Equal(t, wantObj, aws.ToString(got))

			cp, err := client.CopyObject(ctx, &sdk_s3.CopyObjectInput{
				Bucket: aws.String("mp-bucket"), Key: aws.String("copy"), CopySource: aws.String("mp-bucket/big"),
				ChecksumAlgorithm: tt.algo,
			})
			require.NoError(t, err)
			require.NotNil(t, cp.CopyObjectResult)

			copied := map[string]*string{
				"XXHASH64":  cp.CopyObjectResult.ChecksumXXHASH64,
				"XXHASH3":   cp.CopyObjectResult.ChecksumXXHASH3,
				"XXHASH128": cp.CopyObjectResult.ChecksumXXHASH128,
			}[name]
			assert.Equal(t, b64Sum(xxDigest(name, bytes.Join(parts, nil))), aws.ToString(copied))
		})
	}
}

func setUploadPartXX(in *sdk_s3.UploadPartInput, algo, sum string) {
	switch algo {
	case s3.ChecksumXXHASH64:
		in.ChecksumXXHASH64 = aws.String(sum)
	case s3.ChecksumXXHASH3:
		in.ChecksumXXHASH3 = aws.String(sum)
	default:
		in.ChecksumXXHASH128 = aws.String(sum)
	}
}

func setCompletedPartXX(cp *types.CompletedPart, algo, sum string) {
	switch algo {
	case s3.ChecksumXXHASH64:
		cp.ChecksumXXHASH64 = aws.String(sum)
	case s3.ChecksumXXHASH3:
		cp.ChecksumXXHASH3 = aws.String(sum)
	default:
		cp.ChecksumXXHASH128 = aws.String(sum)
	}
}

func TestPutObjectTrailerChecksum(t *testing.T) {
	t.Parallel()

	payload := []byte("trailer-payload")
	good := b64Sum(xxDigest(s3.ChecksumXXHASH64, payload))

	tests := []struct {
		name       string
		algo       string
		trailerVal string
		wantStatus int
	}{
		{name: "xxhash64 ok", algo: "xxhash64", trailerVal: good, wantStatus: http.StatusOK},
		{
			name:       "xxhash64 bad",
			algo:       "xxhash64",
			trailerVal: b64Sum(make([]byte, 8)),
			wantStatus: http.StatusBadRequest,
		},
		{
			name: "crc32 ok", algo: "crc32", trailerVal: s3.CalculateChecksum(payload, "CRC32"),
			wantStatus: http.StatusOK,
		},
		{name: "crc32 bad", algo: "crc32", trailerVal: "AAAAAA==", wantStatus: http.StatusBadRequest},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			handler, _ := newTestHandler(t)
			e := echo.New()
			registry := service.NewRegistry()
			require.NoError(t, registry.Register(handler))
			e.Use(service.NewServiceRouter(registry).RouteHandler())
			srv := httptest.NewServer(e)
			t.Cleanup(srv.Close)

			req, err := http.NewRequestWithContext(t.Context(), http.MethodPut, srv.URL+"/trl-bucket", nil)
			require.NoError(t, err)
			resp, err := srv.Client().Do(req)
			require.NoError(t, err)
			_ = resp.Body.Close()

			body := fmt.Sprintf(
				"%x\r\n%s\r\n0\r\nx-amz-checksum-%s:%s\r\n\r\n",
				len(payload),
				payload,
				tt.algo,
				tt.trailerVal,
			)
			req, err = http.NewRequestWithContext(
				t.Context(),
				http.MethodPut,
				srv.URL+"/trl-bucket/k",
				strings.NewReader(body),
			)
			require.NoError(t, err)
			req.Header.Set("X-Amz-Content-Sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER")
			req.Header.Set("Content-Encoding", "aws-chunked")
			req.Header.Set("X-Amz-Trailer", "x-amz-checksum-"+tt.algo)
			req.Header.Set("X-Amz-Sdk-Checksum-Algorithm", strings.ToUpper(tt.algo))
			req.Header.Set("X-Amz-Decoded-Content-Length", strconv.Itoa(len(payload)))

			resp, err = srv.Client().Do(req)
			require.NoError(t, err)

			out, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()

			assert.Equal(t, tt.wantStatus, resp.StatusCode, string(out))

			if tt.wantStatus != http.StatusOK {
				assert.Contains(t, string(out), "BadDigest")
			}
		})
	}
}
