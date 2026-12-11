package dataplane_test

import (
	"context"
	"testing"

	awsddb "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/dax/dataplane"
)

type stubBackend struct{ dataplane.Backend }

func (stubBackend) GetItem(context.Context, *awsddb.GetItemInput) (*awsddb.GetItemOutput, error) {
	return &awsddb.GetItemOutput{}, nil
}

func (stubBackend) PutItem(context.Context, *awsddb.PutItemInput) (*awsddb.PutItemOutput, error) {
	return &awsddb.PutItemOutput{}, nil
}

type allowAll struct{}

func (allowAll) Authorize(context.Context, dataplane.Credentials, string) bool { return true }

func TestGateFailsClosedWithoutCallerIdentity(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		installed bool
		wantErr   bool
	}{
		{name: "authorizer installed", installed: true, wantErr: true},
		{name: "no authorizer", installed: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			s := dataplane.NewServer(context.Background(), stubBackend{}, nil)
			if tt.installed {
				s.SetAuthorizer(allowAll{})
			}

			gated := dataplane.GatedBackendForTest(s)

			_, getErr := gated.GetItem(context.Background(), &awsddb.GetItemInput{})
			_, putErr := gated.PutItem(context.Background(), &awsddb.PutItemInput{})

			if tt.wantErr {
				require.Error(t, getErr)
				require.Error(t, putErr)
				assert.ErrorContains(t, getErr, "AccessDeniedException")

				return
			}

			require.NoError(t, getErr)
			require.NoError(t, putErr)
		})
	}
}
