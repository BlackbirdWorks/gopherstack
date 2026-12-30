package httputils_test

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/httputils"
)

func TestSigV4Validator_CanonicalPath(t *testing.T) {
	t.Parallel()

	const (
		emailEncoded = "/api/v1/users/a%40b.c"
		emailRaw     = "/api/v1/users/a@b.c"
	)

	tests := []struct {
		name         string
		target       string
		service      string
		singleSigned bool
		wantOK       bool
	}{
		{name: "lambda encoded at", target: emailEncoded, service: "lambda", wantOK: true},
		{name: "lambda raw at", target: emailRaw, service: "lambda", wantOK: true},
		{name: "lambda space", target: "/api/a%20b", service: "lambda", wantOK: true},
		{name: "lambda plus", target: "/api/a+b", service: "lambda", wantOK: true},
		{name: "lambda unicode", target: "/api/%E2%9C%93/caf%C3%A9", service: "lambda", wantOK: true},
		{name: "lambda root", target: "/", service: "lambda", wantOK: true},
		{name: "lambda dot segments", target: "/a/./b//c", service: "lambda", wantOK: true},
		{name: "lambda single refused", target: emailEncoded, service: "lambda", singleSigned: true},
		{name: "lambda single plus refused", target: "/api/a+b", service: "lambda", singleSigned: true},
		{name: "lambda single plain ok", target: "/api/v1/users", service: "lambda", singleSigned: true, wantOK: true},
		{name: "s3 single encoded at", target: emailEncoded, service: "s3", singleSigned: true, wantOK: true},
		{name: "s3 single space", target: "/b/a%20b", service: "s3", singleSigned: true, wantOK: true},
		{name: "s3 single unicode", target: "/b/%E2%9C%93", service: "s3", singleSigned: true, wantOK: true},
		{name: "s3 double refused", target: emailEncoded, service: "s3"},
		{name: "s3express single", target: emailEncoded, service: "s3express", singleSigned: true, wantOK: true},
		{name: "s3 outposts single", target: emailEncoded, service: "s3-outposts", singleSigned: true, wantOK: true},
		{name: "s3tables double", target: emailEncoded, service: "s3tables", wantOK: true},
		{name: "s3tables single refused", target: emailEncoded, service: "s3tables", singleSigned: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequestWithContext(t.Context(), http.MethodDelete, "http://example.com"+tt.target, nil)
			sum := sha256.Sum256(nil)
			creds := aws.Credentials{AccessKeyID: testAKID, SecretAccessKey: testSecret}

			require.NoError(t, v4.NewSigner().SignHTTP(
				t.Context(), creds, req, hex.EncodeToString(sum[:]), tt.service, "us-east-1", time.Now(),
				func(o *v4.SignerOptions) { o.DisableURIPathEscaping = tt.singleSigned },
			))

			sErr := httputils.NewSigV4Validator(testSecret).Verify(req)
			if tt.wantOK {
				assert.Nil(t, sErr)

				return
			}

			require.NotNil(t, sErr)
			assert.Equal(t, "InvalidSignatureException", sErr.Code)
		})
	}
}
