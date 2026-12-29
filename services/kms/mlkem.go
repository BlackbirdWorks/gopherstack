package kms

import (
	"context"
	"crypto/mlkem"
	"crypto/rand"
	"crypto/x509/pkix"
	"encoding/asn1"
	"fmt"

	"github.com/cloudflare/circl/kem/mlkem/mlkem512"
)

const (
	keySpecMLKEM512  = "ML_KEM_512"
	keySpecMLKEM768  = "ML_KEM_768"
	keySpecMLKEM1024 = "ML_KEM_1024"

	// KeyUsageEncapsulateDecapsulate is the key usage for ML-KEM keys.
	KeyUsageEncapsulateDecapsulate = "ENCAPSULATE_DECAPSULATE"

	algoMLKEM     = "ML_KEM"
	opEncapsulate = "Encapsulate"
	opDecapsulate = "Decapsulate"

	bitsPerByte            = 8
	mlkemSharedSecretBytes = 32
	mlkem768CiphertextLen  = 1088
	mlkem1024CiphertextLen = 1568
)

// mlkem512Key is an ML-KEM-512 key from circl (Go's crypto/mlkem has no 512 set), kept with its seed.
type mlkem512Key struct {
	priv *mlkem512.PrivateKey
	pub  *mlkem512.PublicKey
	seed []byte
}

func newMLKEM512Key(seed []byte) (*mlkem512Key, error) {
	if len(seed) != mlkem512.KeySeedSize {
		return nil, fmt.Errorf("%w: ML-KEM-512 seed must be %d bytes", errUnsupportedKeyType, mlkem512.KeySeedSize)
	}

	pub, priv := mlkem512.NewKeyFromSeed(seed)

	return &mlkem512Key{priv: priv, pub: pub, seed: append([]byte(nil), seed...)}, nil
}

func (k *mlkem512Key) encapsulate() ([]byte, []byte, error) {
	seed := make([]byte, mlkem512.EncapsulationSeedSize)
	if _, err := rand.Read(seed); err != nil {
		return nil, nil, fmt.Errorf("ML-KEM-512 encapsulation seed: %w", err)
	}

	ciphertext := make([]byte, mlkem512.CiphertextSize)
	secret := make([]byte, mlkem512.SharedKeySize)
	k.pub.EncapsulateTo(ciphertext, secret, seed)

	return secret, ciphertext, nil
}

func (k *mlkem512Key) decapsulate(ciphertext []byte) []byte {
	secret := make([]byte, mlkem512.SharedKeySize)
	k.priv.DecapsulateTo(secret, ciphertext)

	return secret
}

func oidMLKEM512() asn1.ObjectIdentifier {
	return asn1.ObjectIdentifier{2, 16, 840, 1, 101, 3, 4, 4, 1}
}

// mlkemPrivateKeyPKCS8DER encodes the seed form of the ML-KEM PrivateKeyInfo (draft-ietf-lamps-kyber-certificates).
func mlkemPrivateKeyPKCS8DER(km *keyMaterial) ([]byte, bool, error) {
	var (
		oid  asn1.ObjectIdentifier
		seed []byte
	)

	switch {
	case km.mlkem512 != nil:
		oid, seed = oidMLKEM512(), km.mlkem512.seed
	case km.mlkem768 != nil:
		oid, seed = oidMLKEM768(), km.mlkem768.Bytes()
	case km.mlkem1024 != nil:
		oid, seed = oidMLKEM1024(), km.mlkem1024.Bytes()
	default:
		return nil, false, nil
	}

	return marshalMLKEMPrivateKeyInfo(oid, seed)
}

// marshalMLKEMPrivateKeyInfo encodes version 0, the algorithm and the OCTET STRING holding [0] seed.
func marshalMLKEMPrivateKeyInfo(oid asn1.ObjectIdentifier, seed []byte) ([]byte, bool, error) {
	choice, err := asn1.Marshal(asn1.RawValue{Class: asn1.ClassContextSpecific, Tag: 0, Bytes: seed})
	if err != nil {
		return nil, true, fmt.Errorf("marshaling ML-KEM seed: %w", err)
	}

	var body []byte

	for _, v := range []any{0, pkix.AlgorithmIdentifier{Algorithm: oid}, choice} {
		part, merr := asn1.Marshal(v)
		if merr != nil {
			return nil, true, fmt.Errorf("marshaling ML-KEM private key: %w", merr)
		}

		body = append(body, part...)
	}

	der, err := asn1.Marshal(
		asn1.RawValue{Class: asn1.ClassUniversal, Tag: asn1.TagSequence, IsCompound: true, Bytes: body},
	)
	if err != nil {
		return nil, true, fmt.Errorf("marshaling ML-KEM private key: %w", err)
	}

	return der, true, nil
}

func oidMLKEM768() asn1.ObjectIdentifier {
	return asn1.ObjectIdentifier{2, 16, 840, 1, 101, 3, 4, 4, 2}
}
func oidMLKEM1024() asn1.ObjectIdentifier {
	return asn1.ObjectIdentifier{2, 16, 840, 1, 101, 3, 4, 4, 3}
}

func generateMLKEMKeyMaterial(spec string) (*keyMaterial, error) {
	switch spec {
	case keySpecMLKEM512:
		seed := make([]byte, mlkem512.KeySeedSize)
		if _, err := rand.Read(seed); err != nil {
			return nil, fmt.Errorf("generating ML-KEM-512 seed: %w", err)
		}

		k, err := newMLKEM512Key(seed)
		if err != nil {
			return nil, err
		}

		return &keyMaterial{mlkem512: k}, nil
	case keySpecMLKEM768:
		dk, err := mlkem.GenerateKey768()
		if err != nil {
			return nil, fmt.Errorf("generating ML-KEM-768 key: %w", err)
		}

		return &keyMaterial{mlkem768: dk}, nil
	case keySpecMLKEM1024:
		dk, err := mlkem.GenerateKey1024()
		if err != nil {
			return nil, fmt.Errorf("generating ML-KEM-1024 key: %w", err)
		}

		return &keyMaterial{mlkem1024: dk}, nil
	default:
		return nil, fmt.Errorf("%w: %s", ErrUnsupportedParameter, spec)
	}
}

func mlkemSeed(km *keyMaterial) (string, []byte, bool) {
	switch {
	case km.mlkem512 != nil:
		return keySpecMLKEM512, km.mlkem512.seed, true
	case km.mlkem768 != nil:
		return keySpecMLKEM768, km.mlkem768.Bytes(), true
	case km.mlkem1024 != nil:
		return keySpecMLKEM1024, km.mlkem1024.Bytes(), true
	default:
		return "", nil, false
	}
}

func mlkemFromSeed(spec string, seed []byte) (*keyMaterial, error) {
	switch spec {
	case keySpecMLKEM512:
		k, err := newMLKEM512Key(seed)
		if err != nil {
			return nil, fmt.Errorf("restoring ML-KEM-512 key: %w", err)
		}

		return &keyMaterial{mlkem512: k}, nil
	case keySpecMLKEM768:
		dk, err := mlkem.NewDecapsulationKey768(seed)
		if err != nil {
			return nil, fmt.Errorf("restoring ML-KEM-768 key: %w", err)
		}

		return &keyMaterial{mlkem768: dk}, nil
	case keySpecMLKEM1024:
		dk, err := mlkem.NewDecapsulationKey1024(seed)
		if err != nil {
			return nil, fmt.Errorf("restoring ML-KEM-1024 key: %w", err)
		}

		return &keyMaterial{mlkem1024: dk}, nil
	default:
		return nil, fmt.Errorf("%w: %s", errUnsupportedKeyType, spec)
	}
}

type mlkemSubjectPublicKeyInfo struct {
	Algorithm pkix.AlgorithmIdentifier
	PublicKey asn1.BitString
}

func mlkemPublicKeyDER(km *keyMaterial) ([]byte, bool, error) {
	var (
		oid asn1.ObjectIdentifier
		raw []byte
	)

	switch {
	case km.mlkem512 != nil:
		oid, raw = oidMLKEM512(), make([]byte, mlkem512.PublicKeySize)
		km.mlkem512.pub.Pack(raw)
	case km.mlkem768 != nil:
		oid, raw = oidMLKEM768(), km.mlkem768.EncapsulationKey().Bytes()
	case km.mlkem1024 != nil:
		oid, raw = oidMLKEM1024(), km.mlkem1024.EncapsulationKey().Bytes()
	default:
		return nil, false, nil
	}

	der, err := asn1.Marshal(mlkemSubjectPublicKeyInfo{
		Algorithm: pkix.AlgorithmIdentifier{Algorithm: oid},
		PublicKey: asn1.BitString{Bytes: raw, BitLength: len(raw) * bitsPerByte},
	})
	if err != nil {
		return nil, true, fmt.Errorf("marshaling ML-KEM public key: %w", err)
	}

	return der, true, nil
}

func validateMLKEMRequest(algorithm string) error {
	if algorithm != algoMLKEM {
		return fmt.Errorf("%w: EncapsulationAlgorithm must be %s, got %q", ErrValidation, algoMLKEM, algorithm)
	}

	return nil
}

func (b *InMemoryBackend) mlkemKey(
	ctx context.Context, keyID, op string, grantTokens []string,
) (*Key, *keyMaterial, error) {
	region := getRegion(ctx, b.defaultRegion)

	key, err := b.lookupKey(ctx, keyID, ErrKeyNotFound)
	if err != nil {
		return nil, nil, err
	}

	if key.KeyState != KeyStateEnabled {
		return nil, nil, keyStateError(key)
	}

	if key.KeyUsage != KeyUsageEncapsulateDecapsulate {
		return nil, nil, fmt.Errorf(
			"%w: key %q must have KeyUsage=%s for %s",
			ErrInvalidKeyUsage, key.KeyID, KeyUsageEncapsulateDecapsulate, op,
		)
	}

	if err = b.validateGrantTokenPresence(grantTokens, op); err != nil {
		return nil, nil, err
	}

	km, err := b.requireKeyMaterial(region, key)
	if err != nil {
		return nil, nil, err
	}

	return key, km, nil
}

// Encapsulate generates a shared secret and its ML-KEM encapsulation under the key's public key.
func (b *InMemoryBackend) Encapsulate(ctx context.Context, input *EncapsulateInput) (*EncapsulateOutput, error) {
	if err := validateMLKEMRequest(input.EncapsulationAlgorithm); err != nil {
		return nil, err
	}

	b.mu.RLock(opEncapsulate)
	defer b.mu.RUnlock()

	key, km, err := b.mlkemKey(ctx, input.KeyID, opEncapsulate, input.GrantTokens)
	if err != nil {
		return nil, err
	}

	if input.DryRun {
		return nil, ErrDryRun
	}

	var secret, ciphertext []byte

	switch {
	case km.mlkem512 != nil:
		secret, ciphertext, err = km.mlkem512.encapsulate()
		if err != nil {
			return nil, err
		}
	case km.mlkem768 != nil:
		secret, ciphertext = km.mlkem768.EncapsulationKey().Encapsulate()
	case km.mlkem1024 != nil:
		secret, ciphertext = km.mlkem1024.EncapsulationKey().Encapsulate()
	default:
		return nil, errNoAsymmetricKey
	}

	b.recordLastUsage(getRegion(ctx, b.defaultRegion), key.KeyID, opEncapsulate)

	return &EncapsulateOutput{
		KeyID:                      key.Arn,
		EncapsulationAlgorithm:     algoMLKEM,
		SharedSecret:               secret,
		SharedSecretCiphertextBlob: ciphertext,
	}, nil
}

// Decapsulate recovers the shared secret from an ML-KEM encapsulation; a wrong-key or altered
// ciphertext of the right length yields an unrelated pseudo-random secret (implicit rejection).
func (b *InMemoryBackend) Decapsulate(ctx context.Context, input *DecapsulateInput) (*DecapsulateOutput, error) {
	if err := validateMLKEMRequest(input.EncapsulationAlgorithm); err != nil {
		return nil, err
	}

	if len(input.SharedSecretCiphertextBlob) == 0 {
		return nil, fmt.Errorf("%w: SharedSecretCiphertextBlob must not be empty", ErrValidation)
	}

	b.mu.RLock(opDecapsulate)
	defer b.mu.RUnlock()

	key, km, err := b.mlkemKey(ctx, input.KeyID, opDecapsulate, input.GrantTokens)
	if err != nil {
		return nil, err
	}

	var secret []byte

	switch {
	case km.mlkem512 != nil:
		secret, err = decapsulate(len(input.SharedSecretCiphertextBlob), mlkem512.CiphertextSize, key.KeyID,
			func() ([]byte, error) { return km.mlkem512.decapsulate(input.SharedSecretCiphertextBlob), nil })
	case km.mlkem768 != nil:
		secret, err = decapsulate(len(input.SharedSecretCiphertextBlob), mlkem768CiphertextLen, key.KeyID,
			func() ([]byte, error) { return km.mlkem768.Decapsulate(input.SharedSecretCiphertextBlob) })
	case km.mlkem1024 != nil:
		secret, err = decapsulate(len(input.SharedSecretCiphertextBlob), mlkem1024CiphertextLen, key.KeyID,
			func() ([]byte, error) { return km.mlkem1024.Decapsulate(input.SharedSecretCiphertextBlob) })
	default:
		err = errNoAsymmetricKey
	}

	if err != nil {
		return nil, err
	}

	if input.DryRun {
		return nil, ErrDryRun
	}

	b.recordLastUsage(getRegion(ctx, b.defaultRegion), key.KeyID, opDecapsulate)

	return &DecapsulateOutput{
		KeyID:                  key.Arn,
		EncapsulationAlgorithm: algoMLKEM,
		SharedSecret:           secret,
	}, nil
}

func decapsulate(got, want int, keyID string, run func() ([]byte, error)) ([]byte, error) {
	if got != want {
		return nil, fmt.Errorf(
			"%w: SharedSecretCiphertextBlob is %d bytes, key %q needs %d", ErrInvalidCiphertext, got, keyID, want,
		)
	}

	return run()
}
