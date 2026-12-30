package secretsmanager_test

import (
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscfg "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	smsdk "github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	smtypes "github.com/aws/aws-sdk-go-v2/service/secretsmanager/types"
	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	"github.com/blackbirdworks/gopherstack/services/secretsmanager"
)

const (
	primaryAccount = "000000000000"
	replicaAccount = "222222222222"
	replicaKey     = "arn:aws:kms:us-east-1:222222222222:key/replica-key"
)

type crossAccountWorld struct {
	backend *secretsmanager.InMemoryBackend
	client  func(account string) *smsdk.Client
}

type sameOrg struct{ same bool }

func (o sameOrg) SameOrganization(string, string) bool { return o.same }

func newCrossAccountWorld(t *testing.T) *crossAccountWorld {
	t.Helper()

	b := secretsmanager.NewInMemoryBackend()
	t.Cleanup(b.StopRotationScheduler)

	e := echo.New()
	e.Use(func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error {
			req := c.Request()
			c.SetRequest(req.WithContext(awsmeta.Set(req.Context(), awsmeta.FromRequest(req, "us-east-1"))))

			return next(c)
		}
	})

	registry := service.NewRegistry()
	require.NoError(t, registry.Register(secretsmanager.NewHandler(b)))
	e.Use(service.NewServiceRouter(registry).RouteHandler())

	srv := httptest.NewServer(e)
	t.Cleanup(srv.Close)

	return &crossAccountWorld{backend: b, client: func(account string) *smsdk.Client {
		key := account
		if account == primaryAccount {
			key = "test"
		}

		cfg, err := awscfg.LoadDefaultConfig(t.Context(), awscfg.WithRegion("us-east-1"),
			awscfg.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(key, "secret", "")))
		require.NoError(t, err)

		return smsdk.NewFromConfig(cfg, func(o *smsdk.Options) { o.BaseEndpoint = aws.String(srv.URL) })
	}}
}

func (w *crossAccountWorld) setup(t *testing.T) (string, string) {
	t.Helper()

	p, err := w.client(primaryAccount).CreateSecret(t.Context(), &smsdk.CreateSecretInput{
		Name: aws.String("db"), SecretString: aws.String("v1"),
	})
	require.NoError(t, err)

	r, err := w.client(replicaAccount).CreateSecret(t.Context(), &smsdk.CreateSecretInput{
		Name: aws.String("db-replica"), KmsKeyId: aws.String(replicaKey), CrossAccountPrimaryARN: p.ARN,
	})
	require.NoError(t, err)

	return aws.ToString(p.ARN), aws.ToString(r.ARN)
}

func TestCreateSecretCrossAccountReplicaValidation(t *testing.T) {
	t.Parallel()

	const primary = "arn:aws:secretsmanager:us-east-1:000000000000:secret:db-AbCdEf"

	tests := []struct {
		in      smsdk.CreateSecretInput
		name    string
		wantErr string
	}{
		{name: "valid", in: smsdk.CreateSecretInput{KmsKeyId: aws.String(replicaKey)}},
		{name: "same account", in: smsdk.CreateSecretInput{
			KmsKeyId: aws.String(replicaKey), CrossAccountPrimaryARN: aws.String(
				"arn:aws:secretsmanager:us-east-1:222222222222:secret:db-AbCdEf",
			)}, wantErr: "InvalidParameterException"},
		{name: "other region", in: smsdk.CreateSecretInput{
			KmsKeyId: aws.String(replicaKey), CrossAccountPrimaryARN: aws.String(
				"arn:aws:secretsmanager:eu-west-1:000000000000:secret:db-AbCdEf",
			)}, wantErr: "InvalidParameterException"},
		{name: "no kms key", in: smsdk.CreateSecretInput{}, wantErr: "InvalidParameterException"},
		{name: "managed kms key", in: smsdk.CreateSecretInput{KmsKeyId: aws.String("alias/aws/secretsmanager")},
			wantErr: "InvalidParameterException"},
		{name: "with value", in: smsdk.CreateSecretInput{
			KmsKeyId: aws.String(replicaKey), SecretString: aws.String("x")}, wantErr: "InvalidParameterException"},
		{name: "with description", in: smsdk.CreateSecretInput{
			KmsKeyId: aws.String(replicaKey), Description: aws.String("x")}, wantErr: "InvalidParameterException"},
		{name: "not an arn", in: smsdk.CreateSecretInput{
			KmsKeyId: aws.String(
				replicaKey,
			),
			CrossAccountPrimaryARN: aws.String("db"),
		}, wantErr: "InvalidParameterException"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			w := newCrossAccountWorld(t)
			in := tt.in
			in.Name = aws.String("replica")

			if in.CrossAccountPrimaryARN == nil {
				in.CrossAccountPrimaryARN = aws.String(primary)
			}

			_, err := w.client(replicaAccount).CreateSecret(t.Context(), &in)
			if tt.wantErr == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestCrossAccountReplicaLifecycle(t *testing.T) {
	t.Parallel()

	w := newCrossAccountWorld(t)
	primaryARN, replicaARN := w.setup(t)
	primary, replica := w.client(primaryAccount), w.client(replicaAccount)

	rd, err := replica.DescribeSecret(t.Context(), &smsdk.DescribeSecretInput{SecretId: aws.String(replicaARN)})
	require.NoError(t, err)
	require.NotNil(t, rd.CrossAccountPrimary)
	assert.Equal(t, primaryARN, aws.ToString(rd.CrossAccountPrimary.PrimarySecretARN))
	assert.Equal(t, smtypes.StatusTypePending, rd.CrossAccountPrimary.ReplicationStatus)

	_, err = primary.GetSecretValue(t.Context(), &smsdk.GetSecretValueInput{SecretId: aws.String(replicaARN)})
	require.Error(t, err, "the replica lives in another account")

	_, err = primary.AssociateCrossAccountReplica(t.Context(), &smsdk.AssociateCrossAccountReplicaInput{
		SecretId: aws.String("db"), CrossAccountReplicaARN: aws.String(replicaARN),
	})
	require.ErrorContains(t, err, "InvalidRequestException", "SameOrg is the default and no organization is wired")

	assoc, err := primary.AssociateCrossAccountReplica(t.Context(), &smsdk.AssociateCrossAccountReplicaInput{
		SecretId: aws.String("db"), CrossAccountReplicaARN: aws.String(replicaARN),
		ReplicaRestriction: smtypes.ReplicaRestrictionTypeNoRestriction,
		ReplicationRoleARN: aws.String("arn:aws:iam::000000000000:role/repl"),
	})
	require.NoError(t, err)
	assert.Equal(t, primaryARN, aws.ToString(assoc.ARN))
	assert.Equal(t, replicaARN, aws.ToString(assoc.CrossAccountReplicaARN))
	assert.Equal(t, smtypes.StatusTypeInSync, assoc.ReplicationStatus)

	pd, err := primary.DescribeSecret(t.Context(), &smsdk.DescribeSecretInput{SecretId: aws.String("db")})
	require.NoError(t, err)
	require.Len(t, pd.CrossAccountReplicas, 1)
	assert.Equal(t, replicaARN, aws.ToString(pd.CrossAccountReplicas[0].ReplicaSecretARN))
	assert.Equal(t, "arn:aws:iam::000000000000:role/repl", aws.ToString(pd.CrossAccountReplicas[0].ReplicationRoleARN))
	assert.Equal(t, smtypes.StatusTypeInSync, pd.CrossAccountReplicas[0].ReplicationStatus)

	got, err := replica.GetSecretValue(t.Context(), &smsdk.GetSecretValueInput{SecretId: aws.String(replicaARN)})
	require.NoError(t, err)
	assert.Equal(t, "v1", aws.ToString(got.SecretString))

	_, err = primary.PutSecretValue(t.Context(), &smsdk.PutSecretValueInput{
		SecretId: aws.String("db"), SecretString: aws.String("v2"),
	})
	require.NoError(t, err)

	got, err = replica.GetSecretValue(t.Context(), &smsdk.GetSecretValueInput{SecretId: aws.String(replicaARN)})
	require.NoError(t, err)
	assert.Equal(t, "v2", aws.ToString(got.SecretString), "primary writes replicate")

	_, err = replica.PutSecretValue(t.Context(), &smsdk.PutSecretValueInput{
		SecretId: aws.String(replicaARN), SecretString: aws.String("direct"),
	})
	require.ErrorContains(t, err, "InvalidRequestException", "a replica is read-only")

	_, err = primary.DeleteSecret(t.Context(), &smsdk.DeleteSecretInput{SecretId: aws.String("db")})
	require.ErrorContains(t, err, "InvalidParameterException", "disassociate before deleting the primary")

	dis, err := primary.DisassociateCrossAccountReplica(t.Context(), &smsdk.DisassociateCrossAccountReplicaInput{
		SecretId: aws.String("db"), CrossAccountReplicaARN: aws.String(replicaARN),
	})
	require.NoError(t, err)
	assert.Equal(t, replicaARN, aws.ToString(dis.CrossAccountReplicaARN))

	rd, err = replica.DescribeSecret(t.Context(), &smsdk.DescribeSecretInput{SecretId: aws.String(replicaARN)})
	require.NoError(t, err)
	assert.Equal(t, smtypes.StatusTypeDetached, rd.CrossAccountPrimary.ReplicationStatus)

	_, err = replica.StopReplicationToReplica(t.Context(), &smsdk.StopReplicationToReplicaInput{
		SecretId: aws.String(replicaARN),
	})
	require.NoError(t, err)

	rd, err = replica.DescribeSecret(t.Context(), &smsdk.DescribeSecretInput{SecretId: aws.String(replicaARN)})
	require.NoError(t, err)
	assert.Nil(t, rd.CrossAccountPrimary, "the promoted replica is a standalone secret")

	_, err = primary.DeleteSecret(t.Context(), &smsdk.DeleteSecretInput{SecretId: aws.String("db")})
	require.NoError(t, err)
}

func TestAssociateCrossAccountReplicaRules(t *testing.T) {
	t.Parallel()

	tests := []struct {
		run     func(t *testing.T, w *crossAccountWorld, primaryARN, replicaARN string) error
		name    string
		wantErr string
	}{
		{name: "same org allowed", run: func(t *testing.T, w *crossAccountWorld, _, replicaARN string) error {
			t.Helper()
			w.backend.SetOrganizationMembership(sameOrg{same: true})

			_, err := w.client(primaryAccount).AssociateCrossAccountReplica(t.Context(),
				&smsdk.AssociateCrossAccountReplicaInput{
					SecretId:               aws.String("db"),
					CrossAccountReplicaARN: aws.String(replicaARN),
				})

			return err
		}},
		{
			name: "other org rejected", wantErr: "InvalidRequestException",
			run: func(t *testing.T, w *crossAccountWorld, _, replicaARN string) error {
				t.Helper()
				w.backend.SetOrganizationMembership(sameOrg{})

				_, err := w.client(primaryAccount).AssociateCrossAccountReplica(t.Context(),
					&smsdk.AssociateCrossAccountReplicaInput{
						SecretId:               aws.String("db"),
						CrossAccountReplicaARN: aws.String(replicaARN),
					})

				return err
			},
		},
		{
			name: "unknown replica", wantErr: "ResourceNotFoundException",
			run: func(t *testing.T, w *crossAccountWorld, _, _ string) error {
				t.Helper()

				_, err := w.client(primaryAccount).AssociateCrossAccountReplica(t.Context(),
					&smsdk.AssociateCrossAccountReplicaInput{
						SecretId:           aws.String("db"),
						ReplicaRestriction: smtypes.ReplicaRestrictionTypeNoRestriction,
						CrossAccountReplicaARN: aws.String(
							"arn:aws:secretsmanager:us-east-1:222222222222:secret:nope-AbCdEf",
						),
					})

				return err
			},
		},
		{
			name: "called from replica account", wantErr: "ResourceNotFoundException",
			run: func(t *testing.T, w *crossAccountWorld, _, replicaARN string) error {
				t.Helper()

				_, err := w.client(replicaAccount).AssociateCrossAccountReplica(t.Context(),
					&smsdk.AssociateCrossAccountReplicaInput{
						SecretId: aws.String("db"), ReplicaRestriction: smtypes.ReplicaRestrictionTypeNoRestriction,
						CrossAccountReplicaARN: aws.String(replicaARN),
					})

				return err
			},
		},
		{
			name: "not a replica of this primary", wantErr: "InvalidRequestException",
			run: func(t *testing.T, w *crossAccountWorld, _, _ string) error {
				t.Helper()

				other, err := w.client(replicaAccount).CreateSecret(t.Context(), &smsdk.CreateSecretInput{
					Name: aws.String("plain"), SecretString: aws.String("x"),
				})
				require.NoError(t, err)

				_, err = w.client(primaryAccount).AssociateCrossAccountReplica(t.Context(),
					&smsdk.AssociateCrossAccountReplicaInput{
						SecretId: aws.String("db"), ReplicaRestriction: smtypes.ReplicaRestrictionTypeNoRestriction,
						CrossAccountReplicaARN: other.ARN,
					})

				return err
			},
		},
		{
			name: "second replica", wantErr: "InvalidRequestException",
			run: func(t *testing.T, w *crossAccountWorld, primaryARN, replicaARN string) error {
				t.Helper()

				in := &smsdk.AssociateCrossAccountReplicaInput{
					SecretId: aws.String("db"), ReplicaRestriction: smtypes.ReplicaRestrictionTypeNoRestriction,
					CrossAccountReplicaARN: aws.String(replicaARN),
				}
				_, err := w.client(primaryAccount).AssociateCrossAccountReplica(t.Context(), in)
				require.NoError(t, err)

				_, err = w.client(primaryAccount).AssociateCrossAccountReplica(t.Context(), in)
				require.NoError(t, err, "repeating the association repairs replication")

				second, err := w.client("333333333333").CreateSecret(t.Context(), &smsdk.CreateSecretInput{
					Name: aws.String(
						"second",
					),
					KmsKeyId:               aws.String(replicaKey),
					CrossAccountPrimaryARN: aws.String(primaryARN),
				})
				require.NoError(t, err)

				in.CrossAccountReplicaARN = second.ARN
				_, err = w.client(primaryAccount).AssociateCrossAccountReplica(t.Context(), in)

				return err
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			w := newCrossAccountWorld(t)
			primaryARN, replicaARN := w.setup(t)

			err := tt.run(t, w, primaryARN, replicaARN)
			if tt.wantErr == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestCrossAccountReplicaPersistence(t *testing.T) {
	t.Parallel()

	w := newCrossAccountWorld(t)
	_, replicaARN := w.setup(t)

	_, err := w.client(primaryAccount).
		AssociateCrossAccountReplica(t.Context(), &smsdk.AssociateCrossAccountReplicaInput{
			SecretId: aws.String("db"), CrossAccountReplicaARN: aws.String(replicaARN),
			ReplicaRestriction: smtypes.ReplicaRestrictionTypeNoRestriction,
		})
	require.NoError(t, err)

	snap := w.backend.Snapshot(t.Context())
	require.NotEmpty(t, snap)

	restored := secretsmanager.NewInMemoryBackend()
	t.Cleanup(restored.StopRotationScheduler)
	require.NoError(t, restored.Restore(t.Context(), snap))

	again := restored.Snapshot(t.Context())
	assert.JSONEq(t, string(snap), string(again))
	assert.Contains(t, string(snap), "crossAccountReplicas")
	assert.Contains(t, string(snap), "crossAccountPrimary")
}
