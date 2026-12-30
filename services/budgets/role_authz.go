package budgets

import (
	"context"
	"errors"
	"fmt"

	"github.com/blackbirdworks/gopherstack/pkgs/arn"
	"github.com/blackbirdworks/gopherstack/pkgs/logger"
	"github.com/blackbirdworks/gopherstack/pkgs/roleauth"
)

const iamBudgetEntityKinds = 3

// SetRoleAuthorizer makes SNS alerts obey the topic policy and actions run under their ExecutionRoleArn.
func (b *InMemoryBackend) SetRoleAuthorizer(a roleauth.Authorizer) {
	b.mu.Lock("SetRoleAuthorizer")
	defer b.mu.Unlock()

	b.roleAuth = a
}

// permittedSubscribers drops SNS subscribers whose topic policy does not allow budgets.amazonaws.com to publish.
func permittedSubscribers(ctx context.Context, auth roleauth.Authorizer, d Delivery) []Subscriber {
	if auth == nil {
		return d.Subscribers
	}

	source := arn.BuildGlobal("budgets", "", d.AccountID, "budget/"+d.BudgetName)
	kept := make([]Subscriber, 0, len(d.Subscribers))

	for _, s := range d.Subscribers {
		if s.SubscriptionType == subSNS {
			err := roleauth.AuthorizeResource(auth, roleauth.PrincipalBudgets, "sns:Publish", s.Address, source)
			if err != nil {
				logger.Load(ctx).WarnContext(ctx, "budgets: SNS topic policy denied alert",
					"topic", s.Address, "error", err)

				continue
			}
		}

		kept = append(kept, s)
	}

	return kept
}

// authorizeRun checks the execution role trusts Budgets and may perform the calls the action makes.
func authorizeRun(auth roleauth.Authorizer, act Action, reverse bool) error {
	if auth == nil || act.Definition == nil {
		return nil
	}

	for _, action := range runActions(act, reverse) {
		err := auth.AuthorizeRole(roleauth.PrincipalBudgets, act.ExecutionRoleArn, action, "*")
		if err == nil {
			continue
		}

		if errors.Is(err, roleauth.ErrNotAssumable) {
			return fmt.Errorf("%w: %w", errExecutionRole, err)
		}

		return err
	}

	return nil
}

var errExecutionRole = errors.New("execution role cannot be assumed by budgets.amazonaws.com")

func runActions(act Action, reverse bool) []string {
	verb := "Attach"
	if reverse {
		verb = "Detach"
	}

	d := act.Definition

	switch act.ActionType {
	case "APPLY_IAM_POLICY":
		return iamRunActions(d.IamActionDefinition, verb)
	case "APPLY_SCP_POLICY":
		return []string{"organizations:" + verb + "Policy"}
	case "RUN_SSM_DOCUMENTS":
		return []string{"ssm:StartAutomationExecution"}
	}

	return nil
}

func iamRunActions(d *IamActionDefinition, verb string) []string {
	if d == nil {
		return nil
	}

	out := make([]string, 0, iamBudgetEntityKinds)

	if len(d.Roles) > 0 {
		out = append(out, "iam:"+verb+"RolePolicy")
	}

	if len(d.Users) > 0 {
		out = append(out, "iam:"+verb+"UserPolicy")
	}

	if len(d.Groups) > 0 {
		out = append(out, "iam:"+verb+"GroupPolicy")
	}

	return out
}

func (b *InMemoryBackend) runAuthorizer() roleauth.Authorizer {
	b.mu.RLock("runAuthorizer")
	defer b.mu.RUnlock()

	return b.roleAuth
}
