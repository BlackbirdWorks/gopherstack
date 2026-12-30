package codepipeline_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/roleauth"
)

type recordingAuthorizer struct {
	err       error
	principal string
	role      string
	action    string
	resource  string
}

func (r *recordingAuthorizer) AuthorizeRole(principal, role, action, resource string) error {
	r.principal, r.role, r.action, r.resource = principal, role, action, resource

	return r.err
}

func TestRunOneAction_RoleAuthorization(t *testing.T) {
	t.Parallel()

	tests := []struct {
		authErr    error
		name       string
		wantStatus string
		wantAction string
	}{
		{name: "allowed", wantStatus: "Succeeded", wantAction: "lambda:InvokeFunction"},
		{name: "denied", authErr: roleauth.ErrAccessDenied, wantStatus: "Failed", wantAction: "lambda:InvokeFunction"},
		{
			name: "not assumable", authErr: roleauth.ErrNotAssumable,
			wantStatus: "Failed", wantAction: "lambda:InvokeFunction",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			h := newTestHandler(t)
			h.Backend.SetLambdaBackend(&fakeLambdaInvoker{})

			auth := &recordingAuthorizer{err: tt.authErr}
			h.Backend.SetRoleAuthorizer(auth)

			ctx := context.Background()
			p := lambdaActionPipeline("authz-"+tt.name, "my-function")
			_, err := h.Backend.CreatePipeline(ctx, p, nil)
			require.NoError(t, err)

			exec, err := h.Backend.StartPipelineExecution(ctx, p.Name)
			require.NoError(t, err)

			assert.Equal(t, tt.wantStatus, exec.Status)
			assert.Equal(t, roleauth.PrincipalPipeline, auth.principal)
			assert.Equal(t, p.RoleArn, auth.role)
			assert.Equal(t, tt.wantAction, auth.action)
			assert.Equal(t, "arn:aws:lambda:us-east-1:000000000000:function:my-function", auth.resource)
		})
	}
}
