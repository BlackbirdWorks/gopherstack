package acm_test

import (
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/aws/aws-sdk-go-v2/aws"
	acmsdk "github.com/aws/aws-sdk-go-v2/service/acm"
	"github.com/aws/aws-sdk-go-v2/service/acm/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/acm"
)

const issuingCA = "arn:aws:acm-pca:us-east-1:" + acctMgmt + ":certificate-authority/issuer"

func requestPrivate(t *testing.T, env *orgEnv, domain string) *acm.Certificate {
	t.Helper()

	c, err := env.backend.RequestCertificate(
		callCtx(acctMgmt, homeRegion), domain, "PRIVATE", "", "", "", issuingCA, "", nil)
	require.NoError(t, err)

	return c
}

func TestPrivateCertificateIssuedByPrivateCA(t *testing.T) {
	t.Parallel()

	ca := &fakeCA{}
	env := newOrgEnv(t, newFakeOrg(true), ca)
	env.putConfig(t)

	c := requestPrivate(t, env, "issued.example.com")
	other := requestPrivate(t, env, "second.example.com")
	local := env.cert(t, acctMgmt, homeRegion, "local.example.com")

	assert.Equal(t, "ISSUED", c.Status)
	assert.NotEmpty(t, c.PcaCertificateArn)
	assert.NotEqual(t, c.PcaCertificateArn, other.PcaCertificateArn)
	assert.Empty(t, local.PcaCertificateArn)

	block, _ := pem.Decode([]byte(c.CertificateBody))
	require.NotNil(t, block)

	leaf, err := x509.ParseCertificate(block.Bytes)
	require.NoError(t, err)
	assert.Equal(t, "fake root", leaf.Issuer.CommonName)
	assert.Equal(t, ca.signerFor().caPEM, c.CertificateChain)

	caCopy, err := env.backend.ImportCertificate(
		callCtx(acctMgmt, homeRegion), ca.signerFor().caPEM, ca.signerFor().keyPEM(t), "", "")
	require.NoError(t, err)

	client := env.client(t, acctMgmt, homeRegion)

	tests := []struct {
		filter types.InventoryFilterStatement
		name   string
		want   []string
	}{
		{
			name:   "pca_certificate_arn",
			filter: pred(&types.InventoryFilterPredicateMemberPcaCertificateArn{Value: c.PcaCertificateArn}),
			want:   []string{c.ARN},
		},
		{
			name:   "pca_certificate_arn_unknown",
			filter: pred(&types.InventoryFilterPredicateMemberPcaCertificateArn{Value: c.PcaCertificateArn + "0"}),
		},
		{
			name: "related_pca_certificate",
			filter: pred(&types.InventoryFilterPredicateMemberRelatedResourceType{
				Value: types.RelatedResourceTypePcaCertificate,
			}),
			want: []string{c.ARN, other.ARN},
		},
		{
			name: "ca_certificate",
			filter: pred(&types.InventoryFilterPredicateMemberPcaCertificateAuthorityArn{
				Value: types.PrivateCaCertificateAuthorityArnPredicate{
					Relationship: types.PrivateCaCertificateAuthorityRelationshipCaCertificate,
					Value:        aws.String(issuingCA),
				},
			}),
			want: []string{caCopy.ARN},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			out, searchErr := client.SearchInventory(t.Context(), &acmsdk.SearchInventoryInput{Filter: tc.filter})
			require.NoError(t, searchErr)

			assert.ElementsMatch(t, tc.want, identifiers(out))
		})
	}
}

func TestPrivateCertificateFailsWhenCAFails(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err  error
		name string
		want string
	}{
		{name: "missing_ca", err: fmt.Errorf("%w: no such CA", acm.ErrCertNotFound), want: "PCA_RESOURCE_NOT_FOUND"},
		{name: "invalid_state", err: fmt.Errorf("%w: CA disabled", acm.ErrConflict), want: "PCA_INVALID_STATE"},
		{name: "invalid_args", err: fmt.Errorf("%w: bad", acm.ErrInvalidParameter), want: "PCA_INVALID_ARGS"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			env := newOrgEnv(t, newFakeOrg(true), &fakeCA{err: tc.err})
			c := requestPrivate(t, env, "broken.example.com")

			assert.Equal(t, "FAILED", c.Status)
			assert.Equal(t, tc.want, c.FailureReason)
			assert.Empty(t, c.PcaCertificateArn)
		})
	}
}

func TestPrivateCertificateIdempotencyIssuesOnce(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		concurrent bool
	}{
		{name: "sequential retry"},
		{name: "concurrent callers", concurrent: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				ca := &fakeCA{}
				env := newOrgEnv(t, newFakeOrg(true), ca)

				request := func() *acm.Certificate {
					c, err := env.backend.RequestCertificate(
						callCtx(
							acctMgmt,
							homeRegion,
						),
						"idem.example.com",
						"PRIVATE",
						"",
						"token-1",
						"",
						issuingCA,
						"",
						nil,
					)
					require.NoError(t, err)

					return c
				}

				if !tc.concurrent {
					first, second := request(), request()
					assert.Equal(t, first.ARN, second.ARN)
					assert.EqualValues(t, 1, ca.issued.Load())

					return
				}

				ca.gate = make(chan struct{})

				const callers = 5

				arns := make([]string, callers)

				var wg sync.WaitGroup

				for i := range callers {
					wg.Go(func() { arns[i] = request().ARN })
				}

				synctest.Wait()
				close(ca.gate)
				wg.Wait()

				assert.EqualValues(t, 1, ca.issued.Load())

				for _, a := range arns {
					assert.Equal(t, arns[0], a)
				}
			})
		})
	}
}
