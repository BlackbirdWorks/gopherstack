package cloudformation_test

import (
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	cfnsdk "github.com/aws/aws-sdk-go-v2/service/cloudformation"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func nestedParentTemplate(childBody string) string {
	return `{"Resources":{"Child":{"Type":"AWS::CloudFormation::Stack","Properties":{"TemplateBody":` +
		quoteJSON(childBody) + `}}}}`
}

func TestNestedStackUpdate(t *testing.T) {
	t.Parallel()

	const (
		v1 = `{"Resources":{"A":{"Type":"AWS::SNS::Topic"}}}`
		v2 = `{"Resources":{"A":{"Type":"AWS::SNS::Topic"},"B":{"Type":"AWS::SNS::Topic"}}}`
		v3 = `{"Resources":{"A":{"Type":"AWS::SNS::Topic"},"Q":{"Type":"AWS::SQS::Queue"}}}`
	)

	tests := []struct {
		name            string
		next            string
		wantParent      string
		wantChild       string
		wantParentError string
		wantChildIDs    []string
		failQueues      bool
	}{
		{
			name: "child updated in place", next: v2,
			wantParent: "UPDATE_COMPLETE", wantChild: "UPDATE_COMPLETE", wantChildIDs: []string{"A", "B"},
		},
		{
			name: "child failure rolls both back", next: v3, failQueues: true,
			wantParent: "UPDATE_ROLLBACK_COMPLETE", wantChild: "UPDATE_ROLLBACK_COMPLETE", wantChildIDs: []string{"A"},
			wantParentError: "Embedded stack",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			e := newTransitionEnv(t)
			parentID := e.createSync(t, "parent", nestedParentTemplate(v1))
			childBefore := e.childStacks(t, parentID)
			require.Len(t, childBefore, 1)

			if tt.failQueues {
				e.failQueues(nil)
			}

			_, err := e.client.UpdateStack(t.Context(), &cfnsdk.UpdateStackInput{
				StackName: aws.String("parent"), TemplateBody: aws.String(nestedParentTemplate(tt.next)),
			})
			require.NoError(t, err)

			assert.Equal(t, tt.wantParent, e.status(t, "parent"))
			assert.Equal(t, tt.wantChild, e.status(t, aws.ToString(childBefore[0].StackId)))
			assert.Equal(t, tt.wantChildIDs, e.resourceIDs(t, aws.ToString(childBefore[0].StackId)))

			if tt.wantParentError != "" {
				out, derr := e.client.DescribeStackEvents(t.Context(), &cfnsdk.DescribeStackEventsInput{
					StackName: aws.String("parent"),
				})
				require.NoError(t, derr)

				reasons := make([]string, 0, len(out.StackEvents))
				for _, ev := range out.StackEvents {
					reasons = append(reasons, aws.ToString(ev.ResourceStatusReason))
				}

				assert.Contains(t, strings.Join(reasons, "\n"), tt.wantParentError)
			}
		})
	}
}

func TestNestedStackUpdateAsync(t *testing.T) {
	t.Parallel()

	const (
		v1 = `{"Resources":{"A":{"Type":"AWS::SNS::Topic"}}}`
		v2 = `{"Resources":{"A":{"Type":"AWS::SNS::Topic"},"B":{"Type":"AWS::SNS::Topic"}}}`
	)

	e := newTransitionEnv(t)
	parentID := e.createSync(t, "parent", nestedParentTemplate(v1))
	childID := aws.ToString(e.childStacks(t, parentID)[0].StackId)

	e.schedule(t)

	_, err := e.client.UpdateStack(t.Context(), &cfnsdk.UpdateStackInput{
		StackName: aws.String("parent"), TemplateBody: aws.String(nestedParentTemplate(v2)),
	})
	require.NoError(t, err)
	assert.Equal(t, "UPDATE_IN_PROGRESS", e.status(t, "parent"))

	for e.status(t, "parent") != "UPDATE_COMPLETE" {
		require.NotEmpty(t, e.sched.queue, "parent stuck in %s", e.status(t, "parent"))
		e.sched.runNext(t)
	}

	assert.Equal(t, "UPDATE_COMPLETE", e.status(t, childID))
	assert.Equal(t, []string{"A", "B"}, e.resourceIDs(t, childID))
}
