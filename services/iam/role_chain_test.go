package iam_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/roleauth"
	"github.com/blackbirdworks/gopherstack/services/iam"
)

func TestAuthorizeRoleChain(t *testing.T) {
	t.Parallel()

	const (
		rdsTrust = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow",` +
			`"Principal":{"Service":"rds.amazonaws.com"},"Action":"sts:AssumeRole"}]}`
		roleTrust = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow",` +
			`"Principal":{"AWS":"%s"},"Action":"sts:AssumeRole"}]}`
		assumeB = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sts:AssumeRole","Resource":"*"}]}`
		readS3  = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`
	)

	tests := []struct {
		name         string
		bTrusts      string
		aPolicy      string
		bPolicy      string
		wantNotAssum bool
		wantDenied   bool
	}{
		{name: "chain allowed", bTrusts: "arn:aws:iam::000000000000:role/a", aPolicy: assumeB, bPolicy: readS3},
		{name: "second role does not trust first", bTrusts: "arn:aws:iam::000000000000:role/other",
			aPolicy: assumeB, bPolicy: readS3, wantNotAssum: true},
		{name: "first role cannot assume second", bTrusts: "arn:aws:iam::000000000000:role/a",
			aPolicy: readS3, bPolicy: readS3, wantDenied: true},
		{name: "last role cannot read", bTrusts: "arn:aws:iam::000000000000:role/a",
			aPolicy: assumeB, bPolicy: assumeB, wantDenied: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := iam.NewInMemoryBackend()
			_, err := b.CreateRole("a", "/", rdsTrust, "")
			require.NoError(t, err)
			_, err = b.CreateRole("other", "/", rdsTrust, "")
			require.NoError(t, err)
			_, err = b.CreateRole("b", "/", sprintTrust(roleTrust, tt.bTrusts), "")
			require.NoError(t, err)
			require.NoError(t, b.PutRolePolicy("a", "p", tt.aPolicy))
			require.NoError(t, b.PutRolePolicy("b", "p", tt.bPolicy))

			auth := iam.NewRoleAuthorizer(b, nil, nil)
			err = auth.AuthorizeRoleChain(roleauth.PrincipalRDS,
				[]string{"arn:aws:iam::000000000000:role/a", "arn:aws:iam::000000000000:role/b"},
				"s3:GetObject", "arn:aws:s3:::lake/k")

			switch {
			case tt.wantNotAssum:
				require.ErrorIs(t, err, roleauth.ErrNotAssumable)
			case tt.wantDenied:
				require.ErrorIs(t, err, roleauth.ErrAccessDenied)
			default:
				require.NoError(t, err)
			}
		})
	}
}

func sprintTrust(format, arn string) string {
	return strings.Replace(format, "%s", arn, 1)
}
