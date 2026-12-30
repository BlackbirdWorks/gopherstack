package stepfunctions_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/stepfunctions"
	"github.com/blackbirdworks/gopherstack/services/stepfunctions/asl"
	"github.com/blackbirdworks/gopherstack/services/stepfunctions/sdkwire"
)

func TestEverySchemaServiceIsReachableFromTaskStates(t *testing.T) {
	t.Parallel()

	svc := stepfunctions.NewSDKIntegration(http.NotFoundHandler(), "us-east-1")

	keys := sdkwire.Keys()
	require.NotEmpty(t, keys)

	for _, key := range keys {
		_, err := svc.SFNCallSDK(t.Context(), asl.SDKCall{Service: key, Action: "noSuchAction"})
		require.Error(t, err)

		fe, ok := err.(*asl.FailError) //nolint:errorlint // the adapter returns the concrete type
		require.True(t, ok, "%T", err)
		assert.NotContains(t, fe.Cause, "not available for service", "service %q is registered but not dispatched", key)
	}
}
