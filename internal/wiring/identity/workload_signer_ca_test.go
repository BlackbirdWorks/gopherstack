package identity

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/service"
	acmpcabackend "github.com/blackbirdworks/gopherstack/services/acmpca"
	iambackend "github.com/blackbirdworks/gopherstack/services/iam"
	stsbackend "github.com/blackbirdworks/gopherstack/services/sts"
)

type signerCAWorld struct {
	iam         *iambackend.InMemoryBackend
	pca         *acmpcabackend.InMemoryBackend
	providerArn string
}

func newSignerCAWorld(t *testing.T) *signerCAWorld {
	t.Helper()

	w := &signerCAWorld{
		iam: iambackend.NewInMemoryBackend(),
		pca: acmpcabackend.NewInMemoryBackend("000000000000", "us-east-1"),
	}
	wireWorkloadIdentity(map[string]service.Registerable{
		"IAM":    iambackend.NewHandler(w.iam),
		"STS":    stsbackend.NewHandler(stsbackend.NewInMemoryBackend()),
		"ACMPCA": acmpcabackend.NewHandler(w.pca),
	})

	prov, err := w.iam.CreateWorkloadIdentityProvider(iambackend.CreateWorkloadIdentityProviderInput{
		ProviderName: "prov", Scheme: "SPIFFE", WorkloadIdentityDomain: "example.org", ResourceScope: "ACCOUNT",
	})
	require.NoError(t, err)

	w.providerArn = prov.Arn

	return w
}

func (w *signerCAWorld) newCA(t *testing.T, keyAlg string, opts ...acmpcabackend.CreateCAOption) string {
	t.Helper()

	ca, err := w.pca.CreateCertificateAuthority(t.Context(), "ROOT", acmpcabackend.CertificateAuthorityConfiguration{
		KeyAlgorithm: keyAlg,
		Subject:      acmpcabackend.CertificateAuthoritySubject{CommonName: "ca " + keyAlg},
	}, opts...)
	require.NoError(t, err)

	return caID(ca.ARN)
}

func (w *signerCAWorld) affiliatedCA(t *testing.T, keyAlg string) string {
	t.Helper()

	return w.newCA(t, keyAlg, acmpcabackend.WithCreateCAUsageMode("SERVICE_AFFILIATED"),
		acmpcabackend.WithCreateCAServiceAffiliation("IAM_WORKLOAD_IDENTITY"))
}

func signerKey(id string) iambackend.WorkloadIdentitySignerKey {
	return iambackend.WorkloadIdentitySignerKey{AccountID: "000000000000", CertificateAuthorityID: id}
}

func (w *signerCAWorld) associations(t *testing.T, id string) []string {
	t.Helper()

	caARN := "arn:aws:acm-pca:us-east-1:000000000000:certificate-authority/" + id
	pg, _, err := w.pca.ListCertificateAuthorityAssociations(
		acmpcabackend.WithRegion(t.Context(), "us-east-1"), caARN, "", 0)
	if errors.Is(err, acmpcabackend.ErrCANotFound) {
		return nil
	}

	require.NoError(t, err)

	out := make([]string, 0, len(pg.Data))
	for _, a := range pg.Data {
		out = append(out, a.ResourceARN)
	}

	return out
}

func TestWorkloadSignerCertificateAuthorityRequirements(t *testing.T) {
	t.Parallel()

	cases := []struct {
		setup   func(t *testing.T, w *signerCAWorld) string
		wantErr error
		name    string
	}{
		{name: "service affiliated ca", setup: func(t *testing.T, w *signerCAWorld) string {
			t.Helper()

			return w.affiliatedCA(t, "EC_prime256v1")
		}},
		{
			name:    "general purpose ca",
			wantErr: iambackend.ErrInvalidInput,
			setup: func(t *testing.T, w *signerCAWorld) string {
				t.Helper()

				return w.newCA(t, "EC_prime256v1")
			},
		},
		{name: "unknown ca", wantErr: iambackend.ErrInvalidInput, setup: func(*testing.T, *signerCAWorld) string {
			return "00000000-0000-0000-0000-000000000000"
		}},
		{
			name:    "wrong affiliation",
			wantErr: iambackend.ErrInvalidInput,
			setup: func(t *testing.T, w *signerCAWorld) string {
				t.Helper()

				return w.newCA(t, "EC_prime256v1", acmpcabackend.WithCreateCAUsageMode("SERVICE_AFFILIATED"),
					acmpcabackend.WithCreateCAServiceAffiliation("OTHER_SERVICE"))
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			w := newSignerCAWorld(t)
			id := tc.setup(t, w)

			err := w.iam.CreateWorkloadIdentityProviderOutboundSigner(t.Context(), w.providerArn, signerKey(id), nil)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				assert.Empty(t, w.associations(t, id))

				return
			}

			require.NoError(t, err)
			assert.Equal(t, []string{w.providerArn}, w.associations(t, id))
		})
	}
}

func TestWorkloadSignerSlotsFollowKeyAlgorithm(t *testing.T) {
	t.Parallel()

	w := newSignerCAWorld(t)
	ec1, ec2 := w.affiliatedCA(t, "EC_prime256v1"), w.affiliatedCA(t, "EC_prime256v1")
	rsa := w.affiliatedCA(t, "RSA_2048")

	require.NoError(
		t,
		w.iam.CreateWorkloadIdentityProviderOutboundSigner(t.Context(), w.providerArn, signerKey(ec1), nil),
	)
	require.NoError(
		t,
		w.iam.CreateWorkloadIdentityProviderOutboundSigner(t.Context(), w.providerArn, signerKey(rsa), nil),
		"a different key algorithm fills its own slot",
	)
	require.ErrorIs(t,
		w.iam.CreateWorkloadIdentityProviderOutboundSigner(t.Context(), w.providerArn, signerKey(ec2), nil),
		iambackend.ErrWorkloadIdentityAlreadyExists, "the EC slot already holds a signer")

	require.NoError(
		t,
		w.iam.UpdateWorkloadIdentityProviderOutboundSigner(t.Context(), w.providerArn, signerKey(ec2), nil),
	)
	assert.Equal(t, []string{w.providerArn}, w.associations(t, ec2))

	other := w.affiliatedCA(t, "EC_secp384r1")
	require.ErrorIs(t,
		w.iam.UpdateWorkloadIdentityProviderOutboundSigner(t.Context(), w.providerArn, signerKey(other), nil),
		iambackend.ErrInvalidInput, "rotation stays inside the slot's key algorithm")
}

func TestWorkloadSignerDeleteReleasesAssociation(t *testing.T) {
	t.Parallel()

	w := newSignerCAWorld(t)
	id := w.affiliatedCA(t, "EC_prime256v1")
	zero := int32(0)

	require.NoError(
		t,
		w.iam.CreateWorkloadIdentityProviderOutboundSigner(t.Context(), w.providerArn, signerKey(id), &zero),
	)
	require.NoError(t, w.iam.DisableWorkloadIdentityProviderOutboundSigner(w.providerArn, "X509"))
	require.NoError(t, w.iam.DeleteWorkloadIdentityProviderOutboundSigner(t.Context(), w.providerArn, signerKey(id)))
	assert.Empty(t, w.associations(t, id))
}
