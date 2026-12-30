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
	in.sealed, in.dataKey, in.sealKey, in.id = nil, "", "", ""

	b.mu.RLock("sealEnvironment")
	c := b.crypter
	b.mu.RUnlock()

	vars := in.ServiceConfig.EnvironmentVariables
	if in.KmsKeyArn == "" || len(vars) == 0 {
		return nil
	}

	if c == nil {
		return validationError("The environment cannot be encrypted under %s: no KMS is available", in.KmsKeyArn)
	}

	in.id = newRevisionID()
	key := b.CanonicalKeyARN(ctx, region, in.KmsKeyArn)

	plain, wrapped, err := c.GenerateDataKey(
		ctx, region, key, revisionContext(revisionARN(region, accountID, fn, in.id)))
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

	in.sealed, in.dataKey, in.sealKey = sealed, base64.StdEncoding.EncodeToString(wrapped), key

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

// sealKeyARN is the key that sealed the environment: the resolved ARN, or the requested reference on older snapshots.
func (r *Revision) sealKeyARN() string {
	if r.EnvKeyArn != "" {
		return r.EnvKeyArn
	}

	return r.KmsKeyArn
}

// hydrateEnvLocked decrypts a revision's environment into memory. A failure is returned and recorded on the
// revision, but never cached: the next call retries, so a recovered key restores the revision.
func (b *InMemoryBackend) hydrateEnvLocked(rev *Revision) error {
	if len(rev.EnvCiphertext) == 0 || rev.plainEnv != nil {
		return nil
	}

	err := b.decryptEnvLocked(rev)
	if err != nil {
		rev.envErr = err

		return err
	}

	rev.envErr = nil

	return nil
}

func (b *InMemoryBackend) decryptEnvLocked(rev *Revision) error {
	if b.crypter == nil {
		return fmt.Errorf("%w: no KMS key is available", errKMSDecryption)
	}

	wrapped, err := base64.StdEncoding.DecodeString(rev.EnvDataKey)
	if err != nil {
		return fmt.Errorf("%w: %w", errKMSDecryption, errEnvCiphertext)
	}

	plainKey, err := b.crypter.Decrypt(
		context.Background(), rev.Region, rev.sealKeyARN(), wrapped, revisionContext(rev.ARN))
	if err != nil {
		return fmt.Errorf("%w: %w", errKMSDecryption, err)
	}

	aead, err := gcm(plainKey)
	if err == nil {
		rev.plainEnv, err = openEnvironment(aead, rev.EnvCiphertext)
	}

	if err != nil {
		return fmt.Errorf("%w: %w", errKMSDecryption, err)
	}

	return nil
}

// revealLocked clones rev with its environment variables in the clear (caller holds the write lock). When the
// environment cannot be decrypted the clone carries no variables and the error is returned.
func (b *InMemoryBackend) revealLocked(rev *Revision) (*Revision, error) {
	err := b.hydrateEnvLocked(rev)

	cp := rev.clone()
	if len(rev.EnvCiphertext) > 0 {
		cp.ServiceConfig.EnvironmentVariables = maps.Clone(rev.plainEnv)
	}

	return cp, err
}

// revealForRead is revealLocked for an API read: an undecryptable environment fails the call.
func (b *InMemoryBackend) revealForRead(rev *Revision) (*Revision, error) {
	cp, err := b.revealLocked(rev)
	if err != nil {
		return nil, fmt.Errorf(
			"%w: the environment of revision %s cannot be decrypted: %w",
			ErrAccessDenied,
			rev.ID,
			err,
		)
	}

	return cp, nil
}
