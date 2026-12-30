package codepipeline_test

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/roleauth"
	"github.com/blackbirdworks/gopherstack/services/codepipeline"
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

type passRoleDenier struct {
	actions []string
	mu      sync.Mutex
}

func (p *passRoleDenier) AuthorizeRole(_, _, action, _ string) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.actions = append(p.actions, action)

	if action == "iam:PassRole" {
		return roleauth.ErrAccessDenied
	}

	return nil
}

func TestCloudFormationDeploy_RoleAuthorization(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		mode string
		want []string
	}{
		{
			name: "create update", mode: "CREATE_UPDATE",
			want: []string{
				"cloudformation:CreateStack", "cloudformation:UpdateStack",
				"cloudformation:DescribeStacks", "iam:PassRole",
			},
		},
		{
			name: "replace on failure", mode: "REPLACE_ON_FAILURE",
			want: []string{
				"cloudformation:CreateStack", "cloudformation:UpdateStack", "cloudformation:DescribeStacks",
				"cloudformation:DeleteStack", "iam:PassRole",
			},
		},
		{name: "delete only", mode: "DELETE_ONLY", want: []string{"cloudformation:DeleteStack", "iam:PassRole"}},
		{
			name: "change set replace", mode: "CHANGE_SET_REPLACE",
			want: []string{"cloudformation:CreateChangeSet", "cloudformation:DeleteChangeSet", "iam:PassRole"},
		},
		{
			name: "change set execute", mode: "CHANGE_SET_EXECUTE",
			want: []string{"cloudformation:ExecuteChangeSet", "iam:PassRole"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			h := newTestHandler(t)
			stacks := &scriptedStacks{script: []codepipeline.StackState{{Status: "CREATE_COMPLETE"}}}
			h.Backend.SetStackDeployer(stacks)

			auth := &passRoleDenier{}
			h.Backend.SetRoleAuthorizer(auth)

			ctx := t.Context()
			decl := builtinPipeline("p", awsDeploy("CloudFormation", map[string]string{
				"ActionMode": tt.mode, "StackName": "s", "ChangeSetName": "cs",
				"RoleArn": "arn:aws:iam::000000000000:role/cfn",
			}))
			_, err := h.Backend.CreatePipeline(ctx, decl, nil)
			require.NoError(t, err)

			exec, err := h.Backend.StartPipelineExecution(ctx, "p")
			require.NoError(t, err)
			assert.Equal(t, "Failed", exec.Status)

			auth.mu.Lock()
			defer auth.mu.Unlock()

			assert.Equal(t, tt.want, auth.actions)
			assert.Zero(t, stacks.deleted)
		})
	}
}
