package iam

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"
)

const (
	wiCARegion             = "us-east-1"
	wiCAStatusActive       = "ACTIVE"
	wiCATypeRoot           = "ROOT"
	wiCATypeSubordinate    = "SUBORDINATE"
	wiCAUsageAffiliated    = "SERVICE_AFFILIATED"
	wiCAServiceAffiliation = "IAM_WORKLOAD_IDENTITY"
	wiCAAlgorithmECP256    = "EC_prime256v1"
	wiCAAlgorithmECP384    = "EC_secp384r1"
	wiCAAlgorithmECP521    = "EC_secp521r1"
	wiCAAlgorithmRSA2048   = "RSA_2048"
	wiCAAlgorithmRSA3072   = "RSA_3072"
	wiCAAlgorithmRSA4096   = "RSA_4096"
	wiSigningECDSASHA256   = "ECDSA_SHA_256"
	wiSigningECDSASHA384   = "ECDSA_SHA_384"
	wiSigningECDSASHA512   = "ECDSA_SHA_512"
	wiSigningRSASHA256     = "RSASSA_PKCS1_V1_5_SHA_256"
	wiSigningRSASHA384     = "RSASSA_PKCS1_V1_5_SHA_384"
)

// ErrWorkloadCANotFound is returned by a WorkloadCAResolver when the certificate authority does not exist.
var ErrWorkloadCANotFound = errors.New("certificate authority not found")

// WorkloadCA is what IAM reads from AWS Private CA about a workload identity signer's certificate authority.
type WorkloadCA struct {
	Status             string
	Type               string
	KeyAlgorithm       string
	UsageMode          string
	ServiceAffiliation string
}

// WorkloadCAResolver reads and associates the Private CA behind an X.509 outbound signer.
// Errors wrap ErrWorkloadCANotFound when the certificate authority is absent.
type WorkloadCAResolver interface {
	DescribeWorkloadCA(ctx context.Context, region string, k WorkloadIdentitySignerKey) (WorkloadCA, error)
	AssociateWorkloadCA(ctx context.Context, region string, k WorkloadIdentitySignerKey, providerArn string) error
	DisassociateWorkloadCA(ctx context.Context, region string, k WorkloadIdentitySignerKey, providerArn string) error
}

// SetWorkloadCAResolver wires the Private CA lookups used by the X.509 outbound signer operations.
func (b *InMemoryBackend) SetWorkloadCAResolver(r WorkloadCAResolver) {
	b.rootBackend().caResolver.Store(&r)
}

func (b *InMemoryBackend) workloadCAResolver() WorkloadCAResolver {
	p := b.rootBackend().caResolver.Load()
	if p == nil {
		return nil
	}

	return *p
}

func signingAlgorithmForKey(keyAlgorithm string) string {
	switch keyAlgorithm {
	case wiCAAlgorithmECP256:
		return wiSigningECDSASHA256
	case wiCAAlgorithmECP384:
		return wiSigningECDSASHA384
	case wiCAAlgorithmECP521:
		return wiSigningECDSASHA512
	case wiCAAlgorithmRSA2048:
		return wiSigningRSASHA256
	case wiCAAlgorithmRSA3072, wiCAAlgorithmRSA4096:
		return wiSigningRSASHA384
	default:
		return ""
	}
}

func validateWorkloadCA(k WorkloadIdentitySignerKey, ca WorkloadCA) error {
	switch {
	case ca.Status != wiCAStatusActive:
		return fmt.Errorf("%w: certificate authority %q is %s, not ACTIVE", ErrInvalidInput,
			k.CertificateAuthorityID, ca.Status)
	case ca.Type != wiCATypeRoot && ca.Type != wiCATypeSubordinate:
		return fmt.Errorf("%w: certificate authority %q has type %s, not ROOT or SUBORDINATE", ErrInvalidInput,
			k.CertificateAuthorityID, ca.Type)
	case signingAlgorithmForKey(ca.KeyAlgorithm) == "":
		return fmt.Errorf("%w: certificate authority %q key algorithm %q is not supported", ErrInvalidInput,
			k.CertificateAuthorityID, ca.KeyAlgorithm)
	case ca.UsageMode != wiCAUsageAffiliated || ca.ServiceAffiliation != wiCAServiceAffiliation:
		return fmt.Errorf("%w: certificate authority %q is not a service-affiliated certificate authority for %s",
			ErrInvalidInput, k.CertificateAuthorityID, wiCAServiceAffiliation)
	}

	return nil
}

// verifyWorkloadCA checks the Private CA against the signer requirements; with no resolver wired the
// signer is accepted unverified in the empty-algorithm slot.
func (b *InMemoryBackend) verifyWorkloadCA(ctx context.Context, k WorkloadIdentitySignerKey) (WorkloadCA, error) {
	r := b.workloadCAResolver()
	if r == nil {
		return WorkloadCA{}, nil
	}

	ca, err := r.DescribeWorkloadCA(ctx, wiCARegion, k)
	if err != nil {
		if errors.Is(err, ErrWorkloadCANotFound) {
			return WorkloadCA{}, fmt.Errorf("%w: certificate authority %q not found in %s",
				ErrInvalidInput, k.CertificateAuthorityID, wiCARegion)
		}

		return WorkloadCA{}, err
	}

	if vErr := validateWorkloadCA(k, ca); vErr != nil {
		return WorkloadCA{}, vErr
	}

	return ca, nil
}

func (b *InMemoryBackend) associateWorkloadCA(
	ctx context.Context,
	k WorkloadIdentitySignerKey,
	providerArn string,
) error {
	r := b.workloadCAResolver()
	if r == nil {
		return nil
	}

	return r.AssociateWorkloadCA(ctx, wiCARegion, k, providerArn)
}

func (b *InMemoryBackend) disassociateWorkloadCA(ctx context.Context, k WorkloadIdentitySignerKey, providerArn string) {
	if r := b.workloadCAResolver(); r != nil {
		_ = r.DisassociateWorkloadCA(ctx, wiCARegion, k, providerArn)
	}
}

// releaseWorkloadCA frees the association; a refusal other than "already gone" blocks the deletion.
func (b *InMemoryBackend) releaseWorkloadCA(
	ctx context.Context,
	k WorkloadIdentitySignerKey,
	providerArn string,
) error {
	r := b.workloadCAResolver()
	if r == nil {
		return nil
	}

	if err := r.DisassociateWorkloadCA(ctx, wiCARegion, k, providerArn); err != nil &&
		!errors.Is(err, ErrWorkloadCANotFound) {
		return err
	}

	return nil
}

func newSigner(k WorkloadIdentitySignerKey, ca WorkloadCA, start time.Time) WorkloadIdentitySigner {
	return WorkloadIdentitySigner{
		AccountID:              k.AccountID,
		CertificateAuthorityID: k.CertificateAuthorityID,
		KeyAlgorithm:           ca.KeyAlgorithm,
		SigningAlgorithm:       signingAlgorithmForKey(ca.KeyAlgorithm),
		StartSigningTime:       start,
	}
}

func slotIndexes(signers []WorkloadIdentitySigner, keyAlgorithm string) []int {
	var out []int

	for i := range signers {
		if signers[i].KeyAlgorithm == keyAlgorithm {
			out = append(out, i)
		}
	}

	return slices.Clip(out)
}
