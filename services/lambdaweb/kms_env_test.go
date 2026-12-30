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

func TestRevisionEnvironmentRecoversAfterKeyOutage(t *testing.T) {
	t.Parallel()

	tests := []struct {
		call func(t *testing.T, fresh *testEnv, created *lwsdk.CreateWebFunctionOutput) error
		name string
	}{
		{
			name: "get revision",
			call: func(t *testing.T, fresh *testEnv, created *lwsdk.CreateWebFunctionOutput) error {
				t.Helper()

				got, err := fresh.backend.GetWebFunctionRevision(
					testRegion,
					"app",
					aws.ToString(created.Revision.RevisionId),
				)
				if err == nil {
					assert.Equal(t, map[string]string{"SECRET": "hunter2"}, got.ServiceConfig.EnvironmentVariables)
				}

				return err
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			src := newTestEnv(t)
			crypt := &fakeCrypter{}
			src.backend.SetKeyCrypter(crypt)

			rc := revisionConfig()
			rc.KmsKeyArn = aws.String(envKeyARN)
			rc.ServiceConfig.EnvironmentVariables = map[string]string{"SECRET": "hunter2"}

			created, err := src.client.CreateWebFunction(t.Context(), &lwsdk.CreateWebFunctionInput{
				FunctionName: aws.String("app"), RevisionConfig: rc, EndpointConfig: endpointConfig(),
			})
			require.NoError(t, err)

			fresh := newTestEnv(t)
			fresh.backend.SetKeyCrypter(crypt)
			require.NoError(t, fresh.backend.Restore(t.Context(), src.backend.Snapshot(t.Context())))

			crypt.fail.Store(true)
			require.ErrorIs(t, tc.call(t, fresh, created), lambdaweb.ErrAccessDenied)

			crypt.fail.Store(false)
			require.NoError(t, tc.call(t, fresh, created))
		})
	}
}

func TestRevisionEnvironmentLaunchRecoversAfterKeyOutage(t *testing.T) {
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

	fresh := newTestEnv(t)
	fresh.backend.SetKeyCrypter(crypt)
	fresh.backend.SetLauncher(l)
	fresh.backend.SetUpstreamTransport(&upstream{})
	require.NoError(t, fresh.backend.Restore(t.Context(), env.backend.Snapshot(t.Context())))
	fresh.settle()

	serve := func() int {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
		r.Host = aws.ToString(created.Endpoint.DomainName)
		w := httptest.NewRecorder()

		require.True(t, fresh.backend.ServeEndpoint(w, r))

		return w.Code
	}

	crypt.fail.Store(true)
	assert.Equal(t, http.StatusBadGateway, serve())

	crypt.fail.Store(false)
	assert.Equal(t, http.StatusOK, serve())
	assert.Equal(t, "hunter2", l.env.Load())
}

func TestCreateWebFunctionLeavesCallerInputUntouched(t *testing.T) {
	t.Parallel()

	env := newTestEnv(t)
	env.backend.SetKeyCrypter(&fakeCrypter{})

	in := lambdaweb.RevisionInput{
		S3:        lambdaweb.S3Object{Bucket: "code", Key: "app.zip"},
		Runtime:   "nodejs24.x",
		KmsKeyArn: envKeyARN,
		ServiceConfig: lambdaweb.ServiceConfig{
			ExecutionRoleArn: testRoleARN, EnvironmentVariables: map[string]string{"A": "old"},
		},
	}

	_, err := env.backend.CreateWebFunction(
		t.Context(),
		testRegion,
		lambdaweb.CreateFunctionInput{Name: "one", Revision: &in},
	)
	require.NoError(t, err)

	in.KmsKeyArn = ""
	in.ServiceConfig.EnvironmentVariables = map[string]string{"A": "new"}

	_, err = env.backend.CreateWebFunction(
		t.Context(),
		testRegion,
		lambdaweb.CreateFunctionInput{Name: "two", Revision: &in},
	)
	require.NoError(t, err)

	fresh := newTestEnv(t)
	require.NoError(t, fresh.backend.Restore(t.Context(), env.backend.Snapshot(t.Context())))

	revs, err := fresh.backend.ListWebFunctionRevisions(testRegion, "two", lambdaweb.ListOptions{})
	require.NoError(t, err)
	require.Len(t, revs.Data, 1)
	assert.Equal(t, map[string]string{"A": "new"}, revs.Data[0].ServiceConfig.EnvironmentVariables)
}

func TestKeyedEnvironmentNeedsCrypter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		key     *string
		vars    map[string]string
		name    string
		crypter bool
		wantErr bool
	}{
		{name: "keyed env without crypter", key: aws.String(keyARN), vars: map[string]string{"A": "b"}, wantErr: true},
		{name: "keyed env with crypter", key: aws.String(keyARN), vars: map[string]string{"A": "b"}, crypter: true},
		{name: "keyed without env", key: aws.String(keyARN)},
		{name: "env without key", vars: map[string]string{"A": "b"}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			env := newTestEnv(t)
			if tc.crypter {
				env.backend.SetKeyCrypter(&fakeCrypter{})
			}

			rc := revisionConfig()
			rc.KmsKeyArn = tc.key
			rc.ServiceConfig.EnvironmentVariables = tc.vars

			_, err := env.client.CreateWebFunction(t.Context(), &lwsdk.CreateWebFunctionInput{
				FunctionName: aws.String("app"), RevisionConfig: rc,
			})
			if tc.wantErr {
				require.ErrorContains(t, err, "ValidationException")

				return
			}

			require.NoError(t, err)
		})
	}
}

func TestListRevisionsSurvivesKeyOutage(t *testing.T) {
	t.Parallel()

	src := newTestEnv(t)
	crypt := &fakeCrypter{}
	src.backend.SetKeyCrypter(crypt)

	rc := revisionConfig()
	rc.KmsKeyArn = aws.String(envKeyARN)
	rc.ServiceConfig.EnvironmentVariables = map[string]string{"SECRET": "hunter2"}

	_, err := src.client.CreateWebFunction(t.Context(), &lwsdk.CreateWebFunctionInput{
		FunctionName: aws.String("app"), RevisionConfig: rc, EndpointConfig: endpointConfig(),
	})
	require.NoError(t, err)

	fresh := newTestEnv(t)
	fresh.backend.SetKeyCrypter(crypt)
	require.NoError(t, fresh.backend.Restore(t.Context(), src.backend.Snapshot(t.Context())))

	crypt.fail.Store(true)

	listed, err := fresh.client.ListWebFunctionRevisions(t.Context(),
		&lwsdk.ListWebFunctionRevisionsInput{FunctionName: aws.String("app")})
	require.NoError(t, err, "listing revision summaries needs no environment")
	assert.Len(t, listed.Revisions, 1)

	crypt.fail.Store(false)

	got, err := fresh.backend.ListWebFunctionRevisions(testRegion, "app", lambdaweb.ListOptions{})
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"SECRET": "hunter2"}, got.Data[0].ServiceConfig.EnvironmentVariables)
}

const movingAlias = "alias/moving"

type movingKeys struct{ target atomic.Value }

func (*movingKeys) CheckKey(context.Context, string, string) error { return nil }

func (m *movingKeys) ResolveKey(_ context.Context, _, ref string) (string, error) {
	if ref == movingAlias {
		return m.target.Load().(string), nil
	}

	return ref, nil
}

type aliasCrypter struct {
	keys  *movingKeys
	inner fakeCrypter
}

func (c *aliasCrypter) GenerateDataKey(
	ctx context.Context, region, key string, ec map[string]string,
) ([]byte, []byte, error) {
	key, _ = c.keys.ResolveKey(ctx, region, key)

	return c.inner.GenerateDataKey(ctx, region, key, ec)
}

func (c *aliasCrypter) Decrypt(
	ctx context.Context, region, key string, ct []byte, ec map[string]string,
) ([]byte, error) {
	key, _ = c.keys.ResolveKey(ctx, region, key)

	return c.inner.Decrypt(ctx, region, key, ct, ec)
}

func TestRevisionEnvironmentSurvivesAliasRetarget(t *testing.T) {
	t.Parallel()

	const (
		oldKey = "arn:aws:kms:us-east-1:123456789012:key/old"
		newKey = "arn:aws:kms:us-east-1:123456789012:key/new"
	)

	keys := &movingKeys{}
	keys.target.Store(oldKey)

	env := newTestEnv(t)
	env.backend.SetKeyChecker(keys)
	env.backend.SetKeyCrypter(&aliasCrypter{keys: keys})

	rc := revisionConfig()
	rc.KmsKeyArn = aws.String(movingAlias)
	rc.ServiceConfig.EnvironmentVariables = map[string]string{"SECRET": "hunter2"}

	created, err := env.client.CreateWebFunction(t.Context(), &lwsdk.CreateWebFunctionInput{
		FunctionName: aws.String("app"), RevisionConfig: rc, EndpointConfig: endpointConfig(),
	})
	require.NoError(t, err)
	env.settle()

	id := aws.ToString(created.Revision.RevisionId)
	keys.target.Store(newKey)

	assert.Equal(t, oldKey, env.backend.RevisionKeyARN(testRegion, "", "app", id), "authorizes the sealing key")

	fresh := newTestEnv(t)
	fresh.backend.SetKeyChecker(keys)
	fresh.backend.SetKeyCrypter(&aliasCrypter{keys: keys})
	require.NoError(t, fresh.backend.Restore(t.Context(), env.backend.Snapshot(t.Context())))

	got, err := fresh.backend.GetWebFunctionRevision(testRegion, "app", id)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"SECRET": "hunter2"}, got.ServiceConfig.EnvironmentVariables)
}
