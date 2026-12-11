package app

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/service"
	"github.com/blackbirdworks/gopherstack/services/dax"
	"github.com/blackbirdworks/gopherstack/services/dynamodb"
)

func TestWireDAXDynamoDB_SharesBackend(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		wantShared bool
	}{
		{name: "in-memory backend is shared", wantShared: true},
		{name: "unsupported backend keeps private store"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			appCtx := &service.AppContext{JanitorCtx: t.Context()}
			daxSvc, err := (&dax.Provider{}).Init(appCtx)
			require.NoError(t, err)

			db := dynamodb.NewInMemoryDB()
			ddbH := dynamodb.NewHandler(db)
			if !tt.wantShared {
				ddbH.Backend = nil
			}

			byName := map[string]service.Registerable{"DAX": daxSvc, "DynamoDB": ddbH}
			wireCrossServiceDependencies(appCtx, []service.Registerable{daxSvc, ddbH}, byName)

			got := daxSvc.(*dax.Handler).DataPlaneBackend()
			require.NotNil(t, got)

			if tt.wantShared {
				assert.Same(t, db, got)
			} else {
				assert.NotSame(t, db, got)
			}
		})
	}
}
