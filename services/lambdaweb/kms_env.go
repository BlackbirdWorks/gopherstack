package lambdaweb

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"maps"
)

const encContextRevisionArn = "aws:lambda:WebFunctionRevisionArn"

var errEnvCiphertext = errors.New("environment ciphertext is malformed")

// KeyCrypter wraps and unwraps the data key that protects a revision's environment variables.
type KeyCrypter interface {
	GenerateDataKey(
		ctx context.Context, region, keyARN string, encContext map[string]string,
	) (plain, wrapped []byte, err error)
	Decrypt(ctx context.Context, region, keyARN string, ciphertext []byte, encContext map[string]string) ([]byte, error)
}

// SetKeyCrypter wires environment-variable encryption under revision KMS keys.
func (b *InMemoryBackend) SetKeyCrypter(c KeyCrypter) {
	b.mu.Lock("SetKeyCrypter")
	defer b.mu.Unlock()

	b.crypter = c
}

func revisionContext(revisionARN string) map[string]string {
	return map[string]string{encContextRevisionArn: revisionARN}
}

func gcm(key []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("aes cipher: %w", err)
	}

	return cipher.NewGCM(block)
}

// sealEnvironment envelope-encrypts in's environment variables under its KMS key; a revision keeps only the
// wrapped data key and the sealed values.
func (b *InMemoryBackend) sealEnvironment(ctx context.Context, region, fn, accountID string, in *RevisionInput) error {
	b.mu.RLock("sealEnvironment")
	c := b.crypter
	b.mu.RUnlock()

	vars := in.ServiceConfig.EnvironmentVariables
	if c == nil || in.KmsKeyArn == "" || len(vars) == 0 {
		return nil
	}

	in.id = newRevisionID()

	plain, wrapped, err := c.GenerateDataKey(
		ctx, region, in.KmsKeyArn, revisionContext(revisionARN(region, accountID, fn, in.id)))
	if err != nil {
		return validationError("The KMS key %s cannot be used: %v", in.KmsKeyArn, err)
	}

	aead, err := gcm(plain)
	if err != nil {
		return validationError("The KMS key %s cannot be used: %v", in.KmsKeyArn, err)
	}

	sealed := make(map[string]string, len(vars))

	for k, v := range vars {
		nonce := make([]byte, aead.NonceSize())
		if _, err = rand.Read(nonce); err != nil {
			return validationError("The environment could not be encrypted: %v", err)
		}

		sealed[k] = base64.StdEncoding.EncodeToString(aead.Seal(nonce, nonce, []byte(v), []byte(k)))
	}

	in.sealed, in.dataKey = sealed, base64.StdEncoding.EncodeToString(wrapped)

	return nil
}

func openEnvironment(aead cipher.AEAD, sealed map[string]string) (map[string]string, error) {
	plain := make(map[string]string, len(sealed))

	for k, enc := range sealed {
		raw, err := base64.StdEncoding.DecodeString(enc)
		if err != nil || len(raw) < aead.NonceSize() {
			return nil, errEnvCiphertext
		}

		pt, err := aead.Open(nil, raw[:aead.NonceSize()], raw[aead.NonceSize():], []byte(k))
		if err != nil {
			return nil, errEnvCiphertext
		}

		plain[k] = string(pt)
	}

	return plain, nil
}

// hydrateEnvLocked decrypts a revision's environment into memory once; a failure is kept on the revision so the
// next environment launch reports it.
func (b *InMemoryBackend) hydrateEnvLocked(rev *Revision) {
	if len(rev.EnvCiphertext) == 0 || rev.plainEnv != nil || rev.envErr != nil {
		return
	}

	if b.crypter == nil {
		rev.envErr = fmt.Errorf("%w: no KMS key is available", errKMSDecryption)

		return
	}

	wrapped, err := base64.StdEncoding.DecodeString(rev.EnvDataKey)
	if err != nil {
		rev.envErr = fmt.Errorf("%w: %w", errKMSDecryption, errEnvCiphertext)

		return
	}

	plainKey, err := b.crypter.Decrypt(
		context.Background(), rev.Region, rev.KmsKeyArn, wrapped, revisionContext(rev.ARN))
	if err != nil {
		rev.envErr = fmt.Errorf("%w: %w", errKMSDecryption, err)

		return
	}

	aead, err := gcm(plainKey)
	if err == nil {
		rev.plainEnv, err = openEnvironment(aead, rev.EnvCiphertext)
	}

	if err != nil {
		rev.envErr = fmt.Errorf("%w: %w", errKMSDecryption, err)
	}
}

// revealLocked clones rev with its environment variables in the clear (caller holds the write lock).
func (b *InMemoryBackend) revealLocked(rev *Revision) *Revision {
	b.hydrateEnvLocked(rev)

	cp := rev.clone()
	if len(rev.EnvCiphertext) > 0 {
		cp.ServiceConfig.EnvironmentVariables = maps.Clone(rev.plainEnv)
	}

	return cp
}
