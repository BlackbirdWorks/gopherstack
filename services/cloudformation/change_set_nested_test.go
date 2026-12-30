package cloudformation_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	cfnsdk "github.com/aws/aws-sdk-go-v2/service/cloudformation"
	cfntypes "github.com/aws/aws-sdk-go-v2/service/cloudformation/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestChangeSetIncludeNestedStacks(t *testing.T) {
	t.Parallel()

	const (
		v1 = `{"Resources":{"A":{"Type":"AWS::SNS::Topic"}}}`
		v2 = `{"Resources":{"A":{"Type":"AWS::SNS::Topic"},"B":{"Type":"AWS::SNS::Topic"}}}`
	)

	tests := []struct {
		name    string
		include bool
		create  bool
	}{
		{name: "update with nested", include: true},
		{name: "update without nested"},
		{name: "create with nested", include: true, create: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			e := newTransitionEnv(t)
			ctx := t.Context()

			in := &cfnsdk.CreateChangeSetInput{
				StackName: aws.String("root"), ChangeSetName: aws.String("cs"),
				IncludeNestedStacks: aws.Bool(tt.include),
			}

			if tt.create {
				in.ChangeSetType = cfntypes.ChangeSetTypeCreate
				in.TemplateBody = aws.String(nestedParentTemplate(v2))
			} else {
				e.createSync(t, "root", nestedParentTemplate(v1))
				in.TemplateBody = aws.String(nestedParentTemplate(v2))
			}

			created, err := e.client.CreateChangeSet(ctx, in)
			require.NoError(t, err)

			root, err := e.client.DescribeChangeSet(ctx, &cfnsdk.DescribeChangeSetInput{ChangeSetName: created.Id})
			require.NoError(t, err)
			require.Len(t, root.Changes, 1)
			assert.Equal(t, tt.include, aws.ToBool(root.IncludeNestedStacks))
			assert.Empty(t, aws.ToString(root.ParentChangeSetId))

			nestedID := aws.ToString(root.Changes[0].ResourceChange.ChangeSetId)
			if !tt.include {
				assert.Empty(t, nestedID)

				return
			}

			require.NotEmpty(t, nestedID)

			nested, err := e.client.DescribeChangeSet(
				ctx,
				&cfnsdk.DescribeChangeSetInput{ChangeSetName: aws.String(nestedID)},
			)
			require.NoError(t, err)
			assert.Equal(t, aws.ToString(created.Id), aws.ToString(nested.ParentChangeSetId))
			assert.Equal(t, aws.ToString(created.Id), aws.ToString(nested.RootChangeSetId))
			assert.True(t, aws.ToBool(nested.IncludeNestedStacks))

			list, err := e.client.ListChangeSets(ctx, &cfnsdk.ListChangeSetsInput{StackName: nested.StackName})
			require.NoError(t, err)
			require.Len(t, list.Summaries, 1)
			assert.Equal(t, aws.ToString(created.Id), aws.ToString(list.Summaries[0].RootChangeSetId))

			_, err = e.client.ExecuteChangeSet(ctx, &cfnsdk.ExecuteChangeSetInput{ChangeSetName: aws.String(nestedID)})
			require.Error(t, err)
			assert.Equal(t, "InvalidChangeSetStatus", apiCode(err))

			_, err = e.client.ExecuteChangeSet(ctx, &cfnsdk.ExecuteChangeSetInput{ChangeSetName: created.Id})
			require.NoError(t, err)

			after, err := e.client.DescribeChangeSet(
				ctx,
				&cfnsdk.DescribeChangeSetInput{ChangeSetName: aws.String(nestedID)},
			)
			require.NoError(t, err)
			assert.Equal(t, cfntypes.ExecutionStatusExecuteComplete, after.ExecutionStatus)
			assert.Equal(t, []string{"A", "B"}, e.resourceIDs(t, aws.ToString(nested.StackId)))
		})
	}
}

func TestDeleteChangeSetRemovesNested(t *testing.T) {
	t.Parallel()

	e := newTransitionEnv(t)
	ctx := t.Context()

	created, err := e.client.CreateChangeSet(ctx, &cfnsdk.CreateChangeSetInput{
		StackName: aws.String("root"), ChangeSetName: aws.String("cs"), ChangeSetType: cfntypes.ChangeSetTypeCreate,
		IncludeNestedStacks: aws.Bool(true),
		TemplateBody:        aws.String(nestedParentTemplate(`{"Resources":{"A":{"Type":"AWS::SNS::Topic"}}}`)),
	})
	require.NoError(t, err)

	root, err := e.client.DescribeChangeSet(ctx, &cfnsdk.DescribeChangeSetInput{ChangeSetName: created.Id})
	require.NoError(t, err)

	nestedID := aws.String(aws.ToString(root.Changes[0].ResourceChange.ChangeSetId))
	require.NotEmpty(t, aws.ToString(nestedID))
	assert.Equal(t, "REVIEW_IN_PROGRESS", e.status(t, "Child"))

	_, err = e.client.DeleteChangeSet(ctx, &cfnsdk.DeleteChangeSetInput{ChangeSetName: created.Id})
	require.NoError(t, err)

	_, err = e.client.DescribeChangeSet(ctx, &cfnsdk.DescribeChangeSetInput{ChangeSetName: nestedID})
	require.Error(t, err)
	assert.Equal(t, "ChangeSetNotFound", apiCode(err))

	_, err = e.client.DescribeStacks(ctx, &cfnsdk.DescribeStacksInput{StackName: aws.String("Child")})
	require.Error(t, err)
}
