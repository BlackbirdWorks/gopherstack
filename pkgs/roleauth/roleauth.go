// Package roleauth authorizes AWS-service-initiated calls against the customer role the service acts as.
package roleauth

import (
	"errors"
	"strings"
)

// Service principals documented as the trusted principal of each service's execution role.
const (
	PrincipalStates    = "states.amazonaws.com"
	PrincipalEvents    = "events.amazonaws.com"
	PrincipalScheduler = "scheduler.amazonaws.com"
	PrincipalPipes     = "pipes.amazonaws.com"
	PrincipalFirehose  = "firehose.amazonaws.com"
	PrincipalLogs      = "logs.amazonaws.com"
	PrincipalIoT       = "iot.amazonaws.com"
	PrincipalSNS       = "sns.amazonaws.com"
	PrincipalS3        = "s3.amazonaws.com"
	PrincipalRDS       = "rds.amazonaws.com"
	PrincipalLambda    = "lambda.amazonaws.com"
	PrincipalPipeline  = "codepipeline.amazonaws.com"
	PrincipalBudgets   = "budgets.amazonaws.com"
)

const arnFields = 6

var (
	// ErrNotAssumable means the service principal may not assume the role.
	ErrNotAssumable = errors.New("role cannot be assumed by the service")
	// ErrAccessDenied means the role's policies do not allow the action.
	ErrAccessDenied = errors.New("AccessDeniedException")
)

// Authorizer answers whether servicePrincipal, acting as roleArn, may perform action on resource.
type Authorizer interface {
	AuthorizeRole(servicePrincipal, roleArn, action, resource string) error
}

// Authorize is a nil-safe call: a nil Authorizer allows everything (enforcement off).
func Authorize(a Authorizer, servicePrincipal, roleArn, action, resource string) error {
	if a == nil {
		return nil
	}

	return a.AuthorizeRole(servicePrincipal, roleArn, action, resource)
}

// ChainAuthorizer evaluates role chaining: servicePrincipal assumes roleArns[0], each role assumes the next, and
// the last role performs action on resource.
type ChainAuthorizer interface {
	AuthorizeRoleChain(servicePrincipal string, roleArns []string, action, resource string) error
}

// AuthorizeChain is nil-safe. Without chain support only the first hop is evaluated: the service assuming
// roleArns[0] and, for a longer chain, that role's sts:AssumeRole on roleArns[1].
func AuthorizeChain(a Authorizer, servicePrincipal string, roleArns []string, action, resource string) error {
	switch {
	case a == nil || len(roleArns) == 0:
		return nil
	case len(roleArns) == 1:
		return a.AuthorizeRole(servicePrincipal, roleArns[0], action, resource)
	}

	if ca, ok := a.(ChainAuthorizer); ok {
		return ca.AuthorizeRoleChain(servicePrincipal, roleArns, action, resource)
	}

	return a.AuthorizeRole(servicePrincipal, roleArns[0], "sts:AssumeRole", roleArns[1])
}

// ResourceAuthorizer answers whether a service principal may act on a resource under that
// resource's own policy (Lambda, SQS, SNS, S3), given the source ARN and account conditions.
type ResourceAuthorizer interface {
	AuthorizeServiceResource(servicePrincipal, action, resource, sourceARN string) error
}

// AuthorizeResource is nil-safe; an Authorizer without resource-policy support allows everything.
func AuthorizeResource(a Authorizer, servicePrincipal, action, resource, sourceARN string) error {
	ra, ok := a.(ResourceAuthorizer)
	if !ok {
		return nil
	}

	return ra.AuthorizeServiceResource(servicePrincipal, action, resource, sourceARN)
}

// ResourcePolicyAction maps a destination ARN to the action a service principal needs on it.
func ResourcePolicyAction(arn string) (string, bool) {
	switch serviceOf(arn) {
	case "lambda":
		return "lambda:InvokeFunction", true
	case "sqs":
		return "sqs:SendMessage", true
	case "sns":
		return "sns:Publish", true
	case "logs":
		return "logs:PutLogEvents", true
	default:
		return "", false
	}
}

func serviceOf(arn string) string {
	parts := strings.SplitN(arn, ":", arnFields)
	if len(parts) < arnFields {
		return ""
	}

	return parts[2]
}

// TargetAction maps a rule/schedule/pipe target ARN to the IAM action its execution role needs.
func TargetAction(targetARN string) (string, bool) {
	parts := strings.SplitN(targetARN, ":", arnFields)
	if len(parts) < arnFields {
		return "", false
	}

	res := parts[5]

	switch parts[2] {
	case "lambda":
		return "lambda:InvokeFunction", true
	case "sqs":
		return "sqs:SendMessage", true
	case "sns":
		return "sns:Publish", true
	case "states":
		return "states:StartExecution", true
	case "kinesis":
		return "kinesis:PutRecord", true
	case "firehose":
		return "firehose:PutRecord", true
	case "ecs":
		return "ecs:RunTask", true
	case "sagemaker":
		return "sagemaker:StartPipelineExecution", true
	case "execute-api":
		return "execute-api:Invoke", true
	case "events":
		if strings.HasPrefix(res, "api-destination/") {
			return "events:InvokeApiDestination", true
		}

		return "events:PutEvents", true
	default:
		return "", false
	}
}
