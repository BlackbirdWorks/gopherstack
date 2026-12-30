package iot_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/iot"
)

func TestAuthorizeHTTPPublish(t *testing.T) {
	t.Parallel()

	allowDocs := authzResponse("p", 0, 0, allowStmt("iot:Publish", "arn:aws:iot:*:*:topic/devices/*"))

	tests := []struct {
		respond   map[string]any
		headers   map[string]string
		name      string
		authName  string
		topic     string
		wantToken string
		wantErr   bool
	}{
		{
			name: "allowed topic", authName: "a", topic: "devices/one", respond: allowDocs,
			headers: map[string]string{"x-token": "t-1"}, wantToken: "t-1",
		},
		{name: "topic outside policy", authName: "a", topic: "other/one", respond: allowDocs, wantErr: true},
		{
			name: "unauthenticated", authName: "a", topic: "devices/one",
			respond: map[string]any{"isAuthenticated": false}, wantErr: true,
		},
		{name: "unknown authorizer", authName: "missing", topic: "devices/one", respond: allowDocs, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			backend := iot.NewInMemoryBackend()
			lambda := &fakeAuthLambda{respond: func(map[string]any) any { return tt.respond }}
			backend.SetActionTargets(&iot.ActionTargets{Lambda: lambda})

			_, err := backend.CreateAuthorizer(&iot.CreateAuthorizerInput{
				AuthorizerName: "a", AuthorizerFunctionARN: authzLambdaARN, Status: "ACTIVE",
				SigningDisabled: true, TokenKeyName: "x-token",
			})
			require.NoError(t, err)

			err = backend.AuthorizeHTTPPublish(t.Context(), tt.authName, tt.headers, "", tt.topic)
			if tt.wantErr {
				require.ErrorIs(t, err, iot.ErrCustomAuthDenied)

				return
			}

			require.NoError(t, err)
			require.Len(t, lambda.calls(), 1)
			assert.Equal(t, tt.wantToken, lambda.calls()[0]["token"])
		})
	}
}
