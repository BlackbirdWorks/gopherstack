package kms_test

import (
	"encoding/base64"
	"encoding/json/v2"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/kms"
)

const grantAdminPolicy = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":` +
	`"arn:aws:iam::000000000000:user/admin"},"Action":"kms:*","Resource":"*",` +
	`"Condition":{"ArnEquals":{"aws:PrincipalArn":"arn:aws:iam::000000000000:user/admin"}}}]}`

func newGrantKey(t *testing.T, b *kms.InMemoryBackend) string {
	t.Helper()

	out, err := b.CreateKey(t.Context(), &kms.CreateKeyInput{
		Policy: grantAdminPolicy, BypassPolicyLockoutSafetyCheck: true,
	})
	require.NoError(t, err)

	return out.KeyMetadata.Arn
}

func TestGrantReEncryptNeedsBothKeys(t *testing.T) {
	t.Parallel()

	type grantSpec struct {
		ops []string
		src bool
	}

	tests := []struct {
		name    string
		wantErr string
		grants  []grantSpec
		want    int
	}{
		{
			name: "from on source and to on destination", want: http.StatusOK,
			grants: []grantSpec{{ops: []string{"ReEncryptFrom"}, src: true}, {ops: []string{"ReEncryptTo"}}},
		},
		{
			name: "source only", want: http.StatusBadRequest, wantErr: "AccessDeniedException",
			grants: []grantSpec{{ops: []string{"ReEncryptFrom"}, src: true}},
		},
		{
			name: "destination only", want: http.StatusBadRequest, wantErr: "AccessDeniedException",
			grants: []grantSpec{{ops: []string{"ReEncryptTo"}}},
		},
		{
			name: "to granted on the source key", want: http.StatusBadRequest, wantErr: "AccessDeniedException",
			grants: []grantSpec{{ops: []string{"ReEncryptFrom", "ReEncryptTo"}, src: true}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := kms.NewInMemoryBackend()
			h := kms.NewHandler(b)
			srcArn, dstArn := newGrantKey(t, b), newGrantKey(t, b)

			enc, err := b.Encrypt(t.Context(), &kms.EncryptInput{KeyID: srcArn, Plaintext: []byte("hi")})
			require.NoError(t, err)

			for _, g := range tt.grants {
				key := dstArn
				if g.src {
					key = srcArn
				}

				_, err = b.CreateGrant(t.Context(), &kms.CreateGrantInput{
					KeyID: key, GranteePrincipal: grantGranteeArn, Operations: g.ops,
				})
				require.NoError(t, err)
			}

			payload := `{"SourceKeyId":"` + srcArn + `","DestinationKeyId":"` + dstArn +
				`","CiphertextBlob":"` + base64.StdEncoding.EncodeToString(enc.CiphertextBlob) + `"}`
			status, errType := callGrantServer(t, newGrantServer(t, b, h), "ReEncrypt", payload)

			assert.Equal(t, tt.want, status)
			assert.Equal(t, tt.wantErr, errType)
		})
	}
}

func TestGrantCreateGrantStaysWithinParent(t *testing.T) {
	t.Parallel()

	tests := []struct {
		parent  *kms.GrantConstraints
		name    string
		child   string
		wantErr string
		ops     []string
		want    int
	}{
		{
			name: "child within parent operations", ops: []string{"CreateGrant", "Encrypt"},
			child: `"Operations":["Encrypt"]`, want: http.StatusOK,
		},
		{
			name: "child adds an operation", ops: []string{"CreateGrant", "Encrypt"},
			child: `"Operations":["Encrypt","Decrypt"]`, want: http.StatusBadRequest, wantErr: "AccessDeniedException",
		},
		{
			name: "child drops the parent constraint", ops: []string{"CreateGrant", "Encrypt"},
			parent: &kms.GrantConstraints{EncryptionContextSubset: map[string]string{"a": "1"}},
			child:  `"Operations":["Encrypt"]`, want: http.StatusBadRequest, wantErr: "AccessDeniedException",
		},
		{
			name: "child keeps the parent constraint", ops: []string{"CreateGrant", "Encrypt"},
			parent: &kms.GrantConstraints{EncryptionContextSubset: map[string]string{"a": "1"}},
			child:  `"Operations":["Encrypt"],"Constraints":{"EncryptionContextSubset":{"a":"1","b":"2"}}`,
			want:   http.StatusOK,
		},
		{
			name: "child equals contradicts the parent subset", ops: []string{"CreateGrant", "Encrypt"},
			parent: &kms.GrantConstraints{EncryptionContextSubset: map[string]string{"a": "1"}},
			child: `"Operations":["Encrypt"],"Constraints":{"EncryptionContextEquals":{"a":"2"},` +
				`"EncryptionContextSubset":{"a":"1"}}`,
			want: http.StatusBadRequest, wantErr: "AccessDeniedException",
		},
		{
			name: "child value equals the expanded parent variable", ops: []string{"CreateGrant", "Encrypt"},
			parent: &kms.GrantConstraints{EncryptionContextSubset: map[string]string{"tenant": "${aws:username}"}},
			child:  `"Operations":["Encrypt"],"Constraints":{"EncryptionContextSubset":{"tenant":"grantee"}}`,
			want:   http.StatusBadRequest, wantErr: "AccessDeniedException",
		},
		{
			name: "child repeats the literal parent variable", ops: []string{"CreateGrant", "Encrypt"},
			parent: &kms.GrantConstraints{EncryptionContextSubset: map[string]string{"tenant": "${aws:username}"}},
			child:  `"Operations":["Encrypt"],"Constraints":{"EncryptionContextSubset":{"tenant":"${aws:username}"}}`,
			want:   http.StatusOK,
		},
		{
			name: "ignored field of the wrong type", ops: []string{"CreateGrant", "Encrypt"},
			child: `"Operations":["Decrypt"],"CiphertextBlob":0`,
			want:  http.StatusBadRequest, wantErr: "AccessDeniedException",
		},
		{
			name: "ignored encryption context of the wrong type", ops: []string{"CreateGrant", "Encrypt"},
			child: `"Operations":["Decrypt"],"EncryptionContext":7`,
			want:  http.StatusBadRequest, wantErr: "AccessDeniedException",
		},
		{
			name: "child constraint differs only in key case", ops: []string{"CreateGrant", "Encrypt"},
			parent: &kms.GrantConstraints{EncryptionContextSubset: map[string]string{"tenant": "1"}},
			child:  `"Operations":["Encrypt"],"Constraints":{"EncryptionContextSubset":{"TENANT":"1"}}`,
			want:   http.StatusBadRequest, wantErr: "AccessDeniedException",
		},
		{
			name: "child keeps both case variants", ops: []string{"CreateGrant", "Encrypt"},
			parent: &kms.GrantConstraints{EncryptionContextSubset: map[string]string{"tenant": "1"}},
			child: `"Operations":["Encrypt"],"Constraints":{"EncryptionContextSubset":` +
				`{"TENANT":"2","tenant":"1"}}`,
			want: http.StatusOK,
		},
		{
			name: "child loosens the constraint value", ops: []string{"CreateGrant", "Encrypt"},
			parent: &kms.GrantConstraints{EncryptionContextSubset: map[string]string{"a": "1"}},
			child:  `"Operations":["Encrypt"],"Constraints":{"EncryptionContextSubset":{"a":"2"}}`,
			want:   http.StatusBadRequest, wantErr: "AccessDeniedException",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := kms.NewInMemoryBackend()
			h := kms.NewHandler(b)
			keyArn := newGrantKey(t, b)

			_, err := b.CreateGrant(t.Context(), &kms.CreateGrantInput{
				KeyID: keyArn, GranteePrincipal: grantGranteeArn, Operations: tt.ops, Constraints: tt.parent,
			})
			require.NoError(t, err)

			payload := `{"KeyId":"` + keyArn + `","GranteePrincipal":"` + grantGranteeArn + `",` + tt.child + `}`
			status, errType := callGrantServer(t, newGrantServer(t, b, h), "CreateGrant", payload)

			assert.Equal(t, tt.want, status)
			assert.Equal(t, tt.wantErr, errType)
		})
	}
}

func TestGrantEncryptionContextConstraintSkipsContextFreeOperations(t *testing.T) {
	t.Parallel()

	b := kms.NewInMemoryBackend()
	h := kms.NewHandler(b)
	keyArn := newGrantKey(t, b)

	_, err := b.CreateGrant(t.Context(), &kms.CreateGrantInput{
		KeyID: keyArn, GranteePrincipal: grantGranteeArn, Operations: []string{"Encrypt", "DescribeKey"},
		Constraints: &kms.GrantConstraints{EncryptionContextSubset: map[string]string{"a": "1"}},
	})
	require.NoError(t, err)

	status, errType := callGrantServer(t, newGrantServer(t, b, h), "DescribeKey", `{"KeyId":"`+keyArn+`"}`)

	assert.Equal(t, http.StatusOK, status)
	assert.Empty(t, errType)
}

func TestGrantReEncryptIgnoresTopLevelEncryptionContext(t *testing.T) {
	t.Parallel()

	tests := []struct {
		encCtx  map[string]string
		name    string
		body    string
		wantErr string
		want    int
	}{
		{name: "stray top-level context", body: `"EncryptionContext":{"a":"1"},`,
			want: http.StatusBadRequest, wantErr: "AccessDeniedException"},
		{name: "real source and destination contexts", want: http.StatusOK,
			encCtx: map[string]string{"a": "1"},
			body:   `"SourceEncryptionContext":{"a":"1"},"DestinationEncryptionContext":{"a":"1"},`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := kms.NewInMemoryBackend()
			h := kms.NewHandler(b)
			srcArn, dstArn := newGrantKey(t, b), newGrantKey(t, b)
			subset := &kms.GrantConstraints{EncryptionContextSubset: map[string]string{"a": "1"}}

			enc, err := b.Encrypt(t.Context(), &kms.EncryptInput{
				KeyID: srcArn, Plaintext: []byte("hi"), EncryptionContext: tt.encCtx,
			})
			require.NoError(t, err)

			for key, op := range map[string]string{srcArn: "ReEncryptFrom", dstArn: "ReEncryptTo"} {
				_, err = b.CreateGrant(t.Context(), &kms.CreateGrantInput{
					KeyID: key, GranteePrincipal: grantGranteeArn, Operations: []string{op}, Constraints: subset,
				})
				require.NoError(t, err)
			}

			payload := `{` + tt.body + `"SourceKeyId":"` + srcArn + `","DestinationKeyId":"` + dstArn +
				`","CiphertextBlob":"` + base64.StdEncoding.EncodeToString(enc.CiphertextBlob) + `"}`
			status, errType := callGrantServer(t, newGrantServer(t, b, h), "ReEncrypt", payload)

			assert.Equal(t, tt.want, status)
			assert.Equal(t, tt.wantErr, errType)
		})
	}
}

func TestGrantEncryptionContextKeysAreCaseSensitive(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		ctx     string
		wantErr string
		equals  bool
		want    int
	}{
		{name: "exact key", ctx: `{"tenant":"1"}`, want: http.StatusOK},
		{name: "key in another case", ctx: `{"TENANT":"1"}`, want: http.StatusBadRequest,
			wantErr: "AccessDeniedException"},
		{name: "equals exact key", ctx: `{"tenant":"1"}`, equals: true, want: http.StatusOK},
		{name: "equals key in another case", ctx: `{"TENANT":"1"}`, equals: true, want: http.StatusBadRequest,
			wantErr: "AccessDeniedException"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := kms.NewInMemoryBackend()
			h := kms.NewHandler(b)
			keyArn := newGrantKey(t, b)

			c := &kms.GrantConstraints{EncryptionContextSubset: map[string]string{"tenant": "1"}}
			if tt.equals {
				c = &kms.GrantConstraints{EncryptionContextEquals: map[string]string{"tenant": "1"}}
			}

			_, err := b.CreateGrant(t.Context(), &kms.CreateGrantInput{
				KeyID: keyArn, GranteePrincipal: grantGranteeArn, Operations: []string{"Encrypt"}, Constraints: c,
			})
			require.NoError(t, err)

			payload := `{"KeyId":"` + keyArn + `","Plaintext":"aGk=","EncryptionContext":` + tt.ctx + `}`
			status, errType := callGrantServer(t, newGrantServer(t, b, h), "Encrypt", payload)

			assert.Equal(t, tt.want, status)
			assert.Equal(t, tt.wantErr, errType)
		})
	}
}

func TestGrantRejectsWildcardGrantee(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		grantee string
		wantErr bool
	}{
		{name: "concrete", grantee: grantGranteeArn},
		{name: "star", grantee: "*", wantErr: true},
		{name: "arn wildcard", grantee: "arn:aws:iam::000000000000:user/*", wantErr: true},
		{name: "question mark", grantee: "arn:aws:iam::000000000000:user/a?", wantErr: true},
		{name: "policy variable", grantee: "arn:aws:iam::000000000000:user/${aws:username}", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := kms.NewInMemoryBackend()
			_, err := b.CreateGrant(t.Context(), &kms.CreateGrantInput{
				KeyID: newGrantKey(t, b), GranteePrincipal: tt.grantee, Operations: []string{"Encrypt"},
			})

			assert.Equal(t, tt.wantErr, err != nil)
		})
	}
}

func TestGrantConstraintValuesStayLiteral(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		constraint string
		ctx        string
		wantErr    string
		equals     bool
		want       int
	}{
		{name: "expanded username rejected", constraint: "${aws:username}", ctx: "grantee",
			want: http.StatusBadRequest, wantErr: "AccessDeniedException"},
		{name: "literal variable accepted", constraint: "${aws:username}", ctx: "${aws:username}", want: http.StatusOK},
		{name: "equals expanded username rejected", constraint: "${aws:username}", ctx: "grantee", equals: true,
			want: http.StatusBadRequest, wantErr: "AccessDeniedException"},
		{name: "equals literal variable accepted", constraint: "${aws:username}", ctx: "${aws:username}",
			equals: true, want: http.StatusOK},
		{name: "star matches only itself", constraint: "a*", ctx: "ab", want: http.StatusBadRequest,
			wantErr: "AccessDeniedException"},
		{name: "literal star accepted", constraint: "a*", ctx: "a*", want: http.StatusOK},
		{name: "question mark matches only itself", constraint: "a?", ctx: "ab", want: http.StatusBadRequest,
			wantErr: "AccessDeniedException"},
		{name: "literal question mark accepted", constraint: "a?", ctx: "a?", want: http.StatusOK},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := kms.NewInMemoryBackend()
			h := kms.NewHandler(b)
			keyArn := newGrantKey(t, b)

			c := &kms.GrantConstraints{EncryptionContextSubset: map[string]string{"tenant": tt.constraint}}
			if tt.equals {
				c = &kms.GrantConstraints{EncryptionContextEquals: map[string]string{"tenant": tt.constraint}}
			}

			_, err := b.CreateGrant(t.Context(), &kms.CreateGrantInput{
				KeyID: keyArn, GranteePrincipal: grantGranteeArn, Operations: []string{"Encrypt", "CreateGrant"},
				Constraints: c,
			})
			require.NoError(t, err)

			payload, err := json.Marshal(map[string]any{
				"KeyId": keyArn, "Plaintext": "aGk=", "EncryptionContext": map[string]string{"tenant": tt.ctx},
			})
			require.NoError(t, err)

			status, errType := callGrantServer(t, newGrantServer(t, b, h), "Encrypt", string(payload))

			assert.Equal(t, tt.want, status)
			assert.Equal(t, tt.wantErr, errType)
		})
	}
}
