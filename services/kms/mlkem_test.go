package kms_test

import (
	"crypto/mlkem"
	"crypto/x509/pkix"
	"encoding/asn1"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	kmssdk "github.com/aws/aws-sdk-go-v2/service/kms"
	"github.com/aws/aws-sdk-go-v2/service/kms/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/kms"
)

func createMLKEMKey(t *testing.T, c *kmssdk.Client, spec types.KeySpec) string {
	t.Helper()

	out, err := c.CreateKey(t.Context(), &kmssdk.CreateKeyInput{
		KeySpec: spec, KeyUsage: types.KeyUsageTypeEncapsulateDecapsulate,
	})
	require.NoError(t, err)

	return aws.ToString(out.KeyMetadata.KeyId)
}

func mlkemErrCode(t *testing.T, err error) string {
	t.Helper()

	var ae smithy.APIError

	require.ErrorAs(t, err, &ae)

	return ae.ErrorCode()
}

func TestEncapsulateDecapsulate(t *testing.T) {
	t.Parallel()

	cases := []struct {
		spec   types.KeySpec
		ctSize int
	}{
		{spec: types.KeySpecMlKem512, ctSize: 768},
		{spec: types.KeySpecMlKem768, ctSize: 1088},
		{spec: types.KeySpecMlKem1024, ctSize: 1568},
	}

	for _, tc := range cases {
		t.Run(string(tc.spec), func(t *testing.T) {
			t.Parallel()

			c := newTestKMSClient(t, newTestKMSHandler())
			keyID := createMLKEMKey(t, c, tc.spec)

			enc, err := c.Encapsulate(t.Context(), &kmssdk.EncapsulateInput{
				KeyId: aws.String(keyID), EncapsulationAlgorithm: types.EncapsulationAlgorithmSpecMlKem,
			})
			require.NoError(t, err)
			assert.Len(t, enc.SharedSecret, 32)
			assert.Len(t, enc.SharedSecretCiphertextBlob, tc.ctSize)
			assert.Contains(t, aws.ToString(enc.KeyId), keyID)
			assert.Equal(t, types.EncapsulationAlgorithmSpecMlKem, enc.EncapsulationAlgorithm)

			dec, err := c.Decapsulate(t.Context(), &kmssdk.DecapsulateInput{
				KeyId: aws.String(keyID), EncapsulationAlgorithm: types.EncapsulationAlgorithmSpecMlKem,
				SharedSecretCiphertextBlob: enc.SharedSecretCiphertextBlob,
			})
			require.NoError(t, err)
			assert.Equal(t, enc.SharedSecret, dec.SharedSecret)

			other := createMLKEMKey(t, c, tc.spec)
			rejected, err := c.Decapsulate(t.Context(), &kmssdk.DecapsulateInput{
				KeyId: aws.String(other), EncapsulationAlgorithm: types.EncapsulationAlgorithmSpecMlKem,
				SharedSecretCiphertextBlob: enc.SharedSecretCiphertextBlob,
			})
			require.NoError(t, err)
			assert.Len(t, rejected.SharedSecret, 32)
			assert.NotEqual(t, enc.SharedSecret, rejected.SharedSecret)
		})
	}
}

func TestEncapsulateErrors(t *testing.T) {
	t.Parallel()

	cases := []struct {
		run  func(t *testing.T, c *kmssdk.Client, mlkemKey string)
		name string
	}{
		{name: "missing key", run: func(t *testing.T, c *kmssdk.Client, _ string) {
			t.Helper()

			_, err := c.Encapsulate(t.Context(), &kmssdk.EncapsulateInput{
				KeyId: aws.String(
					"1234abcd-12ab-34cd-56ef-1234567890ab",
				), EncapsulationAlgorithm: types.EncapsulationAlgorithmSpecMlKem,
			})
			assert.Equal(t, "NotFoundException", mlkemErrCode(t, err))
		}},
		{name: "wrong usage", run: func(t *testing.T, c *kmssdk.Client, _ string) {
			t.Helper()

			sym, err := c.CreateKey(t.Context(), &kmssdk.CreateKeyInput{})
			require.NoError(t, err)

			_, err = c.Encapsulate(t.Context(), &kmssdk.EncapsulateInput{
				KeyId: sym.KeyMetadata.KeyId, EncapsulationAlgorithm: types.EncapsulationAlgorithmSpecMlKem,
			})
			assert.Equal(t, "InvalidKeyUsageException", mlkemErrCode(t, err))
		}},
		{name: "disabled key", run: func(t *testing.T, c *kmssdk.Client, key string) {
			t.Helper()

			_, err := c.DisableKey(t.Context(), &kmssdk.DisableKeyInput{KeyId: aws.String(key)})
			require.NoError(t, err)

			_, err = c.Encapsulate(t.Context(), &kmssdk.EncapsulateInput{
				KeyId: aws.String(key), EncapsulationAlgorithm: types.EncapsulationAlgorithmSpecMlKem,
			})
			assert.Equal(t, "DisabledException", mlkemErrCode(t, err))
		}},
		{name: "bad ciphertext length", run: func(t *testing.T, c *kmssdk.Client, key string) {
			t.Helper()

			_, err := c.Decapsulate(t.Context(), &kmssdk.DecapsulateInput{
				KeyId: aws.String(key), EncapsulationAlgorithm: types.EncapsulationAlgorithmSpecMlKem,
				SharedSecretCiphertextBlob: []byte("short"),
			})
			assert.Equal(t, "InvalidCiphertextException", mlkemErrCode(t, err))
		}},
		{name: "dry run", run: func(t *testing.T, c *kmssdk.Client, key string) {
			t.Helper()

			_, err := c.Encapsulate(t.Context(), &kmssdk.EncapsulateInput{
				KeyId: aws.String(
					key,
				), EncapsulationAlgorithm: types.EncapsulationAlgorithmSpecMlKem, DryRun: aws.Bool(true),
			})
			assert.Equal(t, "DryRunOperationException", mlkemErrCode(t, err))
		}},
		{name: "spec usage mismatch", run: func(t *testing.T, c *kmssdk.Client, _ string) {
			t.Helper()

			_, err := c.CreateKey(t.Context(), &kmssdk.CreateKeyInput{
				KeySpec: types.KeySpecMlKem768, KeyUsage: types.KeyUsageTypeSignVerify,
			})
			assert.Equal(t, "UnsupportedOperationException", mlkemErrCode(t, err))
		}},
		{name: "encrypt rejects mlkem key", run: func(t *testing.T, c *kmssdk.Client, key string) {
			t.Helper()

			_, err := c.Encrypt(t.Context(), &kmssdk.EncryptInput{KeyId: aws.String(key), Plaintext: []byte("x")})
			require.Error(t, err)
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			c := newTestKMSClient(t, newTestKMSHandler())
			tc.run(t, c, createMLKEMKey(t, c, types.KeySpecMlKem768))
		})
	}
}

func TestMLKEMPublicKeyAndPersistence(t *testing.T) {
	t.Parallel()

	b := kms.NewInMemoryBackend()
	c := newTestKMSClient(t, kms.NewHandler(b))
	keyID := createMLKEMKey(t, c, types.KeySpecMlKem768)

	pub, err := c.GetPublicKey(t.Context(), &kmssdk.GetPublicKeyInput{KeyId: aws.String(keyID)})
	require.NoError(t, err)
	assert.Equal(t, types.KeySpecMlKem768, pub.KeySpec)
	assert.Equal(t, types.KeyUsageTypeEncapsulateDecapsulate, pub.KeyUsage)

	var spki struct {
		Algorithm pkix.AlgorithmIdentifier
		PublicKey asn1.BitString
	}

	_, err = asn1.Unmarshal(pub.PublicKey, &spki)
	require.NoError(t, err)
	assert.Equal(t, "2.16.840.1.101.3.4.4.2", spki.Algorithm.Algorithm.String())

	ek, err := mlkem.NewEncapsulationKey768(spki.PublicKey.Bytes)
	require.NoError(t, err)

	secret, ct := ek.Encapsulate()

	restored := kms.NewInMemoryBackend()
	require.NoError(t, restored.Restore(t.Context(), b.Snapshot(t.Context())))

	rc := newTestKMSClient(t, kms.NewHandler(restored))
	dec, err := rc.Decapsulate(t.Context(), &kmssdk.DecapsulateInput{
		KeyId: aws.String(keyID), EncapsulationAlgorithm: types.EncapsulationAlgorithmSpecMlKem,
		SharedSecretCiphertextBlob: ct,
	})
	require.NoError(t, err)
	assert.Equal(t, secret, dec.SharedSecret)
}

func TestMLKEMPersistenceAcrossSpecs(t *testing.T) {
	t.Parallel()

	for _, spec := range []types.KeySpec{types.KeySpecMlKem512, types.KeySpecMlKem768, types.KeySpecMlKem1024} {
		t.Run(string(spec), func(t *testing.T) {
			t.Parallel()

			b := kms.NewInMemoryBackend()
			c := newTestKMSClient(t, kms.NewHandler(b))
			keyID := createMLKEMKey(t, c, spec)

			enc, err := c.Encapsulate(t.Context(), &kmssdk.EncapsulateInput{
				KeyId: aws.String(keyID), EncapsulationAlgorithm: types.EncapsulationAlgorithmSpecMlKem,
			})
			require.NoError(t, err)

			snap := b.Snapshot(t.Context())
			b2 := kms.NewInMemoryBackend()
			require.NoError(t, b2.Restore(t.Context(), snap))

			dec, err := newTestKMSClient(t, kms.NewHandler(b2)).Decapsulate(t.Context(), &kmssdk.DecapsulateInput{
				KeyId: aws.String(keyID), EncapsulationAlgorithm: types.EncapsulationAlgorithmSpecMlKem,
				SharedSecretCiphertextBlob: enc.SharedSecretCiphertextBlob,
			})
			require.NoError(t, err)
			assert.Equal(t, enc.SharedSecret, dec.SharedSecret)
		})
	}
}

func TestGenerateDataKeyPairMLKEM(t *testing.T) {
	t.Parallel()

	tests := []struct {
		spec types.DataKeyPairSpec
		oid  string
	}{
		{spec: types.DataKeyPairSpecMlKem512, oid: "2.16.840.1.101.3.4.4.1"},
		{spec: types.DataKeyPairSpecMlKem768, oid: "2.16.840.1.101.3.4.4.2"},
		{spec: types.DataKeyPairSpecMlKem1024, oid: "2.16.840.1.101.3.4.4.3"},
	}

	for _, tt := range tests {
		spec, oid := tt.spec, tt.oid

		t.Run(string(spec), func(t *testing.T) {
			t.Parallel()

			c := newTestKMSClient(t, newTestKMSHandler())

			wrap, err := c.CreateKey(t.Context(), &kmssdk.CreateKeyInput{})
			require.NoError(t, err)

			out, err := c.GenerateDataKeyPair(t.Context(), &kmssdk.GenerateDataKeyPairInput{
				KeyId: wrap.KeyMetadata.KeyId, KeyPairSpec: spec,
			})
			require.NoError(t, err)
			assert.Equal(t, spec, out.KeyPairSpec)
			assert.NotEmpty(t, out.PrivateKeyCiphertextBlob)

			var outer asn1.RawValue

			_, err = asn1.Unmarshal(out.PrivateKeyPlaintext, &outer)
			require.NoError(t, err)

			var (
				version int
				alg     pkix.AlgorithmIdentifier
				octets  []byte
			)

			rest, err := asn1.Unmarshal(outer.Bytes, &version)
			require.NoError(t, err)

			rest, err = asn1.Unmarshal(rest, &alg)
			require.NoError(t, err)

			_, err = asn1.Unmarshal(rest, &octets)
			require.NoError(t, err)
			assert.Equal(t, oid, alg.Algorithm.String())
			require.Len(t, octets, 66)
			assert.Equal(t, []byte{0x80, 0x40}, octets[:2])

			var spki struct {
				Algorithm pkix.AlgorithmIdentifier
				PublicKey asn1.BitString
			}

			_, err = asn1.Unmarshal(out.PublicKey, &spki)
			require.NoError(t, err)
			assert.Equal(t, oid, spki.Algorithm.Algorithm.String())

			wo, err := c.GenerateDataKeyPairWithoutPlaintext(
				t.Context(),
				&kmssdk.GenerateDataKeyPairWithoutPlaintextInput{KeyId: wrap.KeyMetadata.KeyId, KeyPairSpec: spec},
			)
			require.NoError(t, err)
			assert.NotEmpty(t, wo.PublicKey)
		})
	}
}
