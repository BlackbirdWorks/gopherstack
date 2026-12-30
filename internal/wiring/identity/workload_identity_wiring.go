package identity

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/blackbirdworks/gopherstack/pkgs/arn"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	acmpcabackend "github.com/blackbirdworks/gopherstack/services/acmpca"
	iambackend "github.com/blackbirdworks/gopherstack/services/iam"
	organizationsbackend "github.com/blackbirdworks/gopherstack/services/organizations"
	stsbackend "github.com/blackbirdworks/gopherstack/services/sts"
)

const (
	arnAccountPart   = 4
	arnTrailingParts = 2
	workloadCASuffix = "certificate-authority/"
)

// wireWorkloadIdentity gives STS the workload identity providers and templates of IAM and the Private CAs of ACM PCA.
func wireWorkloadIdentity(byName map[string]service.Registerable) {
	iamH, iamOK := byName["IAM"].(*iambackend.Handler)
	stsH, stsOK := byName["STS"].(*stsbackend.Handler)

	if !iamOK || !stsOK {
		return
	}

	iamBk, iamBkOK := iamH.Backend.(*iambackend.InMemoryBackend)
	stsBk, stsBkOK := stsH.Backend.(*stsbackend.InMemoryBackend)

	if !iamBkOK || !stsBkOK {
		return
	}

	lookup := stsWorkloadLookup{iam: iamBk}
	if orgH, ok := byName["Organizations"].(*organizationsbackend.Handler); ok {
		if orgBk, bkOK := orgH.Backend.(*organizationsbackend.InMemoryBackend); bkOK {
			lookup.org = orgBk
		}
	}

	stsBk.SetWorkloadIdentityLookup(lookup)

	if pcaH, ok := byName["ACMPCA"].(*acmpcabackend.Handler); ok && pcaH.Backend != nil {
		stsBk.SetCertificateIssuer(stsCertificateIssuer{pca: pcaH.Backend})
		iamBk.SetWorkloadCAResolver(iamWorkloadCAs{pca: pcaH.Backend})
	}
}

type stsWorkloadLookup struct {
	iam *iambackend.InMemoryBackend
	org *organizationsbackend.InMemoryBackend
}

// SameOrganization implements sts.OrganizationMembership over the Organizations account list.
func (l stsWorkloadLookup) SameOrganization(accountA, accountB string) bool {
	if l.org == nil {
		return false
	}

	accounts, err := l.org.ListAccounts()
	if err != nil {
		return false
	}

	var foundA, foundB bool

	for _, a := range accounts {
		if a.Status != "ACTIVE" {
			continue
		}

		foundA = foundA || a.ID == accountA
		foundB = foundB || a.ID == accountB
	}

	return foundA && foundB
}

func ownerAccount(resourceArn string) string {
	parts := strings.SplitN(resourceArn, ":", arnAccountPart+arnTrailingParts)
	if len(parts) <= arnAccountPart {
		return ""
	}

	return parts[arnAccountPart]
}

func (l stsWorkloadLookup) WorkloadProvider(providerArn string) (*stsbackend.WorkloadProvider, error) {
	d, err := l.iam.GetWorkloadIdentityProvider(providerArn)
	if err != nil {
		return nil, errors.Join(stsbackend.ErrWorkloadNotFound, err)
	}

	out := &stsbackend.WorkloadProvider{
		Arn: d.Arn, OwnerAccountID: ownerAccount(d.Arn), Scheme: d.Scheme, Domain: d.WorkloadIdentityDomain,
		ResourceScope: d.ResourceScope,
	}

	for _, s := range d.ActiveX509 {
		out.X509Signers = append(out.X509Signers, stsbackend.WorkloadSigner{
			AccountID: s.AccountID, CertificateAuthorityID: s.CertificateAuthorityID, Status: s.Status,
		})
	}

	return out, nil
}

func (l stsWorkloadLookup) WorkloadTemplate(templateArn string) (*stsbackend.WorkloadTemplate, error) {
	t, err := l.iam.WorkloadTemplateByARN(templateArn)
	if err != nil {
		return nil, errors.Join(stsbackend.ErrWorkloadNotFound, err)
	}

	return &stsbackend.WorkloadTemplate{
		Arn: t.Arn, OwnerAccountID: ownerAccount(t.Arn), ProviderArn: t.ProviderArn, PathPattern: t.PathPattern,
		PathPrefix: t.PathPrefix, AttestationPolicy: t.AttestationPolicy, ResourceScope: t.ResourceScope,
	}, nil
}

func (l stsWorkloadLookup) WorkloadJWTKeys(providerArn string) ([]stsbackend.WorkloadJWTKey, error) {
	keys, err := l.iam.WorkloadJWTPublicKeys(providerArn)
	if err != nil {
		return nil, errors.Join(stsbackend.ErrWorkloadNotFound, err)
	}

	out := make([]stsbackend.WorkloadJWTKey, 0, len(keys))
	for _, k := range keys {
		out = append(out, stsbackend.WorkloadJWTKey{
			SigningAlgorithm: k.SigningAlgorithm, KeyAlgorithm: k.KeyAlgorithm, PublicKeyDER: k.PublicKeyDER,
		})
	}

	return out, nil
}

type stsCertificateIssuer struct {
	pca *acmpcabackend.InMemoryBackend
}

func signerCAArn(region string, s stsbackend.WorkloadSigner) string {
	return arn.Build("acm-pca", region, s.AccountID, workloadCASuffix+s.CertificateAuthorityID)
}

func (c stsCertificateIssuer) IssueWorkloadCertificate(
	ctx context.Context,
	region string,
	signer stsbackend.WorkloadSigner,
	csrPEM, spiffeID string,
	notBefore, notAfter time.Time,
) (string, string, error) {
	ctx = acmpcabackend.WithRegion(ctx, region)
	caARN := signerCAArn(region, signer)

	cert, err := c.pca.IssueCertificate(ctx, caARN, csrPEM, 1, acmpcabackend.WithIssueCertServiceProfile(
		acmpcabackend.ServiceCertificate{NotBefore: notBefore, NotAfter: notAfter, URI: spiffeID},
	))
	if err != nil {
		return "", "", mapWorkloadPCAError(err)
	}

	body, chain, err := c.pca.GetCertificateAuthorityCertificate(ctx, caARN)
	if err != nil {
		return "", "", mapWorkloadPCAError(err)
	}

	return cert.CertBody, strings.TrimSpace(body) + "\n" + chain, nil
}

func (c stsCertificateIssuer) WorkloadCAChain(
	ctx context.Context, region string, signer stsbackend.WorkloadSigner,
) (string, error) {
	pem, err := c.pca.CertificatePEMForARN(acmpcabackend.WithRegion(ctx, region), signerCAArn(region, signer))
	if err != nil {
		return "", mapWorkloadPCAError(err)
	}

	return string(pem), nil
}

func mapWorkloadPCAError(err error) error {
	if errors.Is(err, acmpcabackend.ErrCANotFound) {
		return errors.Join(stsbackend.ErrWorkloadCANotFound, err)
	}

	return err
}

type iamWorkloadCAs struct {
	pca *acmpcabackend.InMemoryBackend
}

func workloadCAArn(region string, k iambackend.WorkloadIdentitySignerKey) string {
	return arn.Build("acm-pca", region, k.AccountID, workloadCASuffix+k.CertificateAuthorityID)
}

func (c iamWorkloadCAs) DescribeWorkloadCA(
	ctx context.Context, region string, k iambackend.WorkloadIdentitySignerKey,
) (iambackend.WorkloadCA, error) {
	ca, err := c.pca.DescribeCertificateAuthority(acmpcabackend.WithRegion(ctx, region), workloadCAArn(region, k))
	if err != nil {
		return iambackend.WorkloadCA{}, mapIAMWorkloadCAError(err)
	}

	return iambackend.WorkloadCA{
		Status:             ca.Status,
		Type:               ca.Type,
		KeyAlgorithm:       ca.CertificateAuthorityConfiguration.KeyAlgorithm,
		UsageMode:          ca.UsageMode,
		ServiceAffiliation: ca.ServiceAffiliationCode,
	}, nil
}

func (c iamWorkloadCAs) AssociateWorkloadCA(
	ctx context.Context, region string, k iambackend.WorkloadIdentitySignerKey, providerArn string,
) error {
	return mapIAMWorkloadCAError(c.pca.CreateCertificateAuthorityAssociation(
		acmpcabackend.WithRegion(ctx, region), workloadCAArn(region, k), providerArn))
}

func (c iamWorkloadCAs) DisassociateWorkloadCA(
	ctx context.Context, region string, k iambackend.WorkloadIdentitySignerKey, providerArn string,
) error {
	return mapIAMWorkloadCAError(c.pca.DeleteCertificateAuthorityAssociation(
		acmpcabackend.WithRegion(ctx, region), workloadCAArn(region, k), providerArn))
}

func mapIAMWorkloadCAError(err error) error {
	if errors.Is(err, acmpcabackend.ErrCANotFound) {
		return errors.Join(iambackend.ErrWorkloadCANotFound, err)
	}

	return err
}
