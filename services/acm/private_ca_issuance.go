package acm

import (
	"context"
	cryptorand "crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"slices"
	"time"
)

// privateCAIssuance is the outcome of asking AWS Private CA to sign a certificate for ACM.
type privateCAIssuance struct {
	notBefore time.Time
	notAfter  time.Time
	body      string
	chain     string
	key       string
	pcaARN    string
	failure   string
	meta      certMetadata
}

// failureReasonForPCA maps a Private CA error to the certificate FailureReason ACM reports.
func failureReasonForPCA(err error) string {
	switch {
	case errors.Is(err, ErrCertNotFound):
		return "PCA_RESOURCE_NOT_FOUND"
	case errors.Is(err, ErrConflict):
		return "PCA_INVALID_STATE"
	case errors.Is(err, ErrInvalidParameter):
		return "PCA_INVALID_ARGS"
	case errors.Is(err, ErrAccessDenied):
		return "PCA_ACCESS_DENIED"
	default:
		return "PCA_REQUEST_FAILED"
	}
}

// issueFromPrivateCA has the CA sign a fresh key's CSR; nil when no Private CA is wired.
func (b *InMemoryBackend) issueFromPrivateCA(
	ctx context.Context, caARN, domainName string, sans []string, keyAlgorithm string,
) *privateCAIssuance {
	_, admin := b.orgState()
	if caARN == "" || admin == nil {
		return nil
	}

	res, reason := requestPrivateCert(ctx, admin, caARN, domainName, sans, keyAlgorithm)
	if reason != "" {
		return &privateCAIssuance{failure: reason}
	}

	return res
}

func requestPrivateCert(
	ctx context.Context, admin PrivateCAAdmin, caARN, domainName string, sans []string, keyAlgorithm string,
) (*privateCAIssuance, string) {
	const requestFailed = "PCA_REQUEST_FAILED"

	priv, _, _, err := generateKey(keyAlgorithm)
	if err != nil {
		return nil, requestFailed
	}

	csrDER, err := x509.CreateCertificateRequest(cryptorand.Reader, &x509.CertificateRequest{
		Subject:  pkix.Name{CommonName: domainName},
		DNSNames: append([]string{domainName}, sans...),
	}, priv)
	if err != nil {
		return nil, requestFailed
	}

	csrPEM := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: csrDER}))

	issued, err := admin.IssueCertificate(
		WithRegion(ctx, arnRegion(caARN)), caARN, csrPEM, int(certValidityDuration/(hoursPerDay*time.Hour)))
	if err != nil {
		return nil, failureReasonForPCA(err)
	}

	_, meta, notBefore, notAfter, err := extractCertMetadataFull(issued.Body)
	if err != nil {
		return nil, requestFailed
	}

	keyPEM, err := encodePrivateKeyPEM(priv)
	if err != nil {
		return nil, requestFailed
	}

	return &privateCAIssuance{
		body: issued.Body, chain: issued.Chain, key: keyPEM, pcaARN: issued.ARN,
		meta: meta, notBefore: notBefore, notAfter: notAfter,
	}, ""
}

func applyPrivateCAIssuance(cert *Certificate, pca *privateCAIssuance) {
	if pca == nil {
		return
	}

	if pca.failure != "" {
		cert.Status = statusFailed
		cert.FailureReason = pca.failure
		cert.IssuedAt = nil

		return
	}

	cert.PcaCertificateArn = pca.pcaARN
	cert.CertificateChain = pca.chain
}

const caCertificateRelationship = "CA_CERTIFICATE"

func samePEMCertificate(a, b string) bool {
	blockA, _ := pem.Decode([]byte(a))
	blockB, _ := pem.Decode([]byte(b))

	return blockA != nil && blockB != nil && slices.Equal(blockA.Bytes, blockB.Bytes)
}

// resolveCACertificatePredicates reads the own certificate of each CA a CA_CERTIFICATE predicate names.
func (b *InMemoryBackend) resolveCACertificatePredicates(ctx context.Context, f *InvFilter) {
	if f == nil {
		return
	}

	if f.Kind == filterKindPred && f.Pred != nil && f.Pred.Kind == predPcaAuthorityArn &&
		f.Pred.Match == caCertificateRelationship {
		if _, admin := b.orgState(); admin != nil {
			if pemText, err := admin.CertificateAuthorityPEM(
				WithRegion(ctx, arnRegion(f.Pred.Value)),
				f.Pred.Value,
			); err == nil {
				f.Pred.caPEM = pemText
			}
		}
	}

	for i := range f.Children {
		b.resolveCACertificatePredicates(ctx, &f.Children[i])
	}
}

// materializeCertificate issues the certificate through Private CA when one is wired, else generates it locally.
func (b *InMemoryBackend) materializeCertificate(
	ctx context.Context, domainName string, sans []string, keyAlgorithm, caArn string,
) (string, string, certMetadata, time.Time, time.Time, *privateCAIssuance, error) {
	certBody, privateKey, certMeta, notBefore, notAfter, err := generateSelfSignedCert(domainName, sans, keyAlgorithm)
	if err != nil {
		if errors.Is(err, errWeakKey) {
			return "", "", certMetadata{}, time.Time{}, time.Time{}, nil,
				fmt.Errorf("%w: %w", ErrRequestCertInvalidParameter, err)
		}

		return "", "", certMetadata{}, time.Time{}, time.Time{}, nil, fmt.Errorf(
			"failed to generate certificate: %w",
			err,
		)
	}

	pca := b.issueFromPrivateCA(ctx, caArn, domainName, sans, keyAlgorithm)
	if pca != nil && pca.failure == "" {
		certBody, privateKey, certMeta = pca.body, pca.key, pca.meta
		notBefore, notAfter = pca.notBefore, pca.notAfter
	}

	return certBody, privateKey, certMeta, notBefore, notAfter, pca, nil
}
