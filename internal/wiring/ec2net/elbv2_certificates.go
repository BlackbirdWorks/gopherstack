package ec2net

import (
	"context"

	acmbackend "github.com/blackbirdworks/gopherstack/services/acm"
)

// CertificateKeyPair returns the ACM certificate body with its chain and private key.
// IAM server certificates carry no private key in the emulator, so they cannot terminate TLS.
func (a *elbv2CertificateResolverAdapter) CertificateKeyPair(certARN string) ([]byte, []byte, bool) {
	if a.acmBackend == nil {
		return nil, nil, false
	}

	return acmKeyPair(a.acmBackend, certARN)
}

func acmKeyPair(b *acmbackend.InMemoryBackend, certARN string) ([]byte, []byte, bool) {
	cert, err := b.DescribeCertificate(context.Background(), certARN)
	if err != nil || cert.PrivateKey == "" || cert.CertificateBody == "" {
		return nil, nil, false
	}

	pemBytes := cert.CertificateBody
	if cert.CertificateChain != "" {
		pemBytes += "\n" + cert.CertificateChain
	}

	return []byte(pemBytes), []byte(cert.PrivateKey), true
}
