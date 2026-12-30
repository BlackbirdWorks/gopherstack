package budgets_test

import (
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	bsdk "github.com/aws/aws-sdk-go-v2/service/budgets"
	"github.com/aws/aws-sdk-go-v2/service/budgets/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/roleauth"
)

type scriptedAuthorizer struct {
	roleErr     error
	resourceErr error
	roleCalls   []string
	mu          sync.Mutex
}

func (s *scriptedAuthorizer) AuthorizeRole(principal, _, action, _ string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.roleCalls = append(s.roleCalls, principal+"|"+action)

	return s.roleErr
}

func (s *scriptedAuthorizer) AuthorizeServiceResource(_, _, _, _ string) error { return s.resourceErr }

func TestAlertDeliveryHonoursTopicPolicy(t *testing.T) {
	t.Parallel()

	tests := []struct {
		resourceErr error
		name        string
		wantSubs    int
	}{
		{name: "allowed", wantSubs: 2},
		{name: "denied", resourceErr: roleauth.ErrAccessDenied, wantSubs: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			f := newFixture(t)
			f.backend.SetRoleAuthorizer(&scriptedAuthorizer{resourceErr: tt.resourceErr})
			f.spend.set(90)

			_, err := f.client.CreateBudget(t.Context(), &bsdk.CreateBudgetInput{
				AccountId: aws.String(testAccount), Budget: costBudget("fire", "100"),
				NotificationsWithSubscribers: []types.NotificationWithSubscribers{{
					Notification: pctNotification(80),
					Subscribers: []types.Subscriber{
						{Address: aws.String(topicARN), SubscriptionType: types.SubscriptionTypeSns},
						email("ops@example.com"),
					},
				}},
			})
			require.NoError(t, err)

			require.Equal(t, 1, f.notifier.count())
			assert.Len(t, f.notifier.sent[0].Subscribers, tt.wantSubs)
		})
	}
}

func TestActionRunsUnderExecutionRole(t *testing.T) {
	t.Parallel()

	tests := []struct {
		roleErr  error
		want     types.ActionStatus
		name     string
		wantRuns int
	}{
		{name: "allowed", wantRuns: 1, want: types.ActionStatusExecutionSuccess},
		{name: "denied", roleErr: roleauth.ErrAccessDenied, want: types.ActionStatusExecutionFailure},
		{name: "not assumable", roleErr: roleauth.ErrNotAssumable, want: types.ActionStatusExecutionFailure},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			f := newFixture(t)
			auth := &scriptedAuthorizer{roleErr: tt.roleErr}
			f.backend.SetRoleAuthorizer(auth)
			createBudget(t, f, "act", "100")

			created, err := f.client.CreateBudgetAction(t.Context(), actionInput("act", types.ApprovalModelAuto, 80))
			require.NoError(t, err)

			f.spend.set(95)

			assert.Equal(t, tt.want, actionStatus(t, f, "act", aws.ToString(created.ActionId)))
			assert.Len(t, f.executor.runs, tt.wantRuns)
			assert.Equal(t, []string{"budgets.amazonaws.com|iam:AttachRolePolicy"}, auth.roleCalls)
		})
	}
}
