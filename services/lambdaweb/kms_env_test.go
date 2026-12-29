package lambdaweb_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/blackbirdworks/gopherstack/services/lambdaweb"

	"github.com/aws/aws-sdk-go-v2/aws"
	lwsdk "github.com/aws/aws-sdk-go-v2/service/lambdaweb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const envKeyARN = "arn:aws:kms:us-east-1:123456789012:key/abc"

var (
	errCrypterDown  = errors.New("kms down")
	errWrongContext = errors.New("wrong key or encryption context")
)

// fakeCrypter is a reversible stand-in for KMS: the wrapped data key is the key bound to the context.
type fakeCrypter struct {
	fail atomic.Bool
}

func (c *fakeCrypter) GenerateDataKey(
	_ context.Context, _, key string, ec map[string]string,
) ([]byte, []byte, error) {
	plain := bytes.Repeat([]byte{7}, 32)

	return plain, append([]byte("wrap:"+key+":"+ec["aws:lambda:WebFunctionRevisionArn"]+":"), plain...), nil
}

func (c *fakeCrypter) Decrypt(_ context.Context, _, key string, ct []byte, ec map[string]string) ([]byte, error) {
	if c.fail.Load() {
		return nil, errCrypterDown
	}

	prefix := []byte("wrap:" + key + ":" + ec["aws:lambda:WebFunctionRevisionArn"] + ":")
	if !bytes.HasPrefix(ct, prefix) {
		return nil, errWrongContext
	}

	return bytes.TrimPrefix(ct, prefix), nil
}

func TestRevisionEnvironmentEncryptedAtRest(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		withKey    bool
		wantSealed bool
	}{
		{name: "with key", withKey: true, wantSealed: true},
		{name: "without key"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			src := newTestEnv(t)
			src.backend.SetKeyCrypter(&fakeCrypter{})

			rc := revisionConfig()
			rc.ServiceConfig.EnvironmentVariables = map[string]string{"SECRET": "hunter2"}

			if tc.withKey {
				rc.KmsKeyArn = aws.String(envKeyARN)
			}

			_, err := src.client.CreateWebFunction(t.Context(), &lwsdk.CreateWebFunctionInput{
				FunctionName: aws.String("app"), RevisionConfig: rc, EndpointConfig: endpointConfig(),
			})
			require.NoError(t, err)

			snap := src.backend.Snapshot(t.Context())
			assert.Equal(t, !tc.wantSealed, bytes.Contains(snap, []byte("hunter2")), "plaintext in snapshot")

			dst := newTestEnv(t)
			dst.backend.SetKeyCrypter(&fakeCrypter{})
			require.NoError(t, dst.backend.Restore(t.Context(), snap))

			revs, err := dst.client.ListWebFunctionRevisions(
				t.Context(), &lwsdk.ListWebFunctionRevisionsInput{FunctionName: aws.String("app")})
			require.NoError(t, err)
			require.Len(t, revs.Revisions, 1)

			got, err := dst.client.GetWebFunctionRevision(t.Context(), &lwsdk.GetWebFunctionRevisionInput{
				FunctionName: aws.String("app"), RevisionId: revs.Revisions[0].RevisionId,
			})
			require.NoError(t, err)
			assert.Equal(t, map[string]string{"SECRET": "hunter2"}, got.ServiceConfig.EnvironmentVariables)
		})
	}
}

func TestRevisionEnvironmentLaunch(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		failOpen bool
		want     int
	}{
		{name: "decrypts for launch", want: http.StatusOK},
		{name: "key unusable at launch", failOpen: true, want: http.StatusBadGateway},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			env := newTestEnv(t)
			crypt := &fakeCrypter{}
			l := &envSpyLauncher{}
			env.backend.SetKeyCrypter(crypt)
			env.backend.SetLauncher(l)
			env.backend.SetUpstreamTransport(&upstream{})

			rc := revisionConfig()
			rc.KmsKeyArn = aws.String(envKeyARN)
			rc.ServiceConfig.EnvironmentVariables = map[string]string{"SECRET": "hunter2"}

			created, err := env.client.CreateWebFunction(t.Context(), &lwsdk.CreateWebFunctionInput{
				FunctionName: aws.String("app"), RevisionConfig: rc, EndpointConfig: endpointConfig(),
			})
			require.NoError(t, err)
			env.settle()

			snap := env.backend.Snapshot(t.Context())
			fresh := newTestEnv(t)
			fresh.backend.SetKeyCrypter(crypt)
			fresh.backend.SetLauncher(l)
			fresh.backend.SetUpstreamTransport(&upstream{})
			require.NoError(t, fresh.backend.Restore(t.Context(), snap))
			fresh.settle()

			crypt.fail.Store(tc.failOpen)

			r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
			r.Host = aws.ToString(created.Endpoint.DomainName)
			w := httptest.NewRecorder()

			require.True(t, fresh.backend.ServeEndpoint(w, r))
			assert.Equal(t, tc.want, w.Code)

			if tc.failOpen {
				assert.Equal(t, "Platform.KMSDecryptionError", w.Header().Get("Lambda-Web-Error-Type"))

				return
			}

			assert.Equal(t, "hunter2", l.env.Load())
		})
	}
}

type envSpyLauncher struct {
	env atomic.Value
}

func (l *envSpyLauncher) Launch(_ context.Context, spec lambdaweb.LaunchSpec) (lambdaweb.Environment, error) {
	l.env.Store(spec.Revision.ServiceConfig.EnvironmentVariables["SECRET"])

	return fixedEnv{}, nil
}
