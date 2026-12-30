package acm_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/acm"
)

// fakeSigner is a CA that really signs the CSRs ACM hands the private CA.
type fakeSigner struct {
	key    *ecdsa.PrivateKey
	cert   *x509.Certificate
	caPEM  string
	mu     sync.Mutex
	serial int64
}

func newFakeSigner() *fakeSigner {
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "fake root"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, _ := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	cert, _ := x509.ParseCertificate(der)

	return &fakeSigner{
		key:   key,
		cert:  cert,
		caPEM: string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})),
	}
}

func (f *fakeCA) signerFor() *fakeSigner {
	if f.signer == nil {
		f.signer = newFakeSigner()
	}

	return f.signer
}

func (f *fakeCA) IssueCertificate(_ context.Context, caARN, csrPEM string, days int) (acm.PrivateCertificate, error) {
	f.issued.Add(1)

	if f.gate != nil {
		<-f.gate
	}

	if f.err != nil {
		return acm.PrivateCertificate{}, f.err
	}

	block, _ := pem.Decode([]byte(csrPEM))
	if block == nil {
		return acm.PrivateCertificate{}, fmt.Errorf("%w: bad CSR", acm.ErrInvalidParameter)
	}

	csr, err := x509.ParseCertificateRequest(block.Bytes)
	if err != nil {
		return acm.PrivateCertificate{}, fmt.Errorf("%w: %w", acm.ErrInvalidParameter, err)
	}

	s := f.signerFor()
	s.mu.Lock()
	s.serial++
	serial := s.serial + 1
	s.mu.Unlock()

	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial), Subject: csr.Subject, DNSNames: csr.DNSNames,
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().AddDate(0, 0, days),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}

	der, err := x509.CreateCertificate(rand.Reader, tmpl, s.cert, csr.PublicKey, s.key)
	if err != nil {
		return acm.PrivateCertificate{}, err
	}

	return acm.PrivateCertificate{
		ARN:   fmt.Sprintf("%s/certificate/%032x", caARN, serial),
		Body:  string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})),
		Chain: s.caPEM,
	}, nil
}

func (f *fakeCA) CertificateAuthorityPEM(context.Context, string) (string, error) {
	if f.err != nil {
		return "", f.err
	}

	return f.signerFor().caPEM, nil
}

func (f *fakeSigner) keyPEM(t *testing.T) string {
	t.Helper()

	der, err := x509.MarshalPKCS8PrivateKey(f.key)
	require.NoError(t, err)

	return string(pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der}))
}
