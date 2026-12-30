package codepipeline

import (
	"errors"

	"github.com/blackbirdworks/gopherstack/pkgs/arn"
	"github.com/blackbirdworks/gopherstack/pkgs/roleauth"
)

const failurePermissionError = "PermissionError"

// SetRoleAuthorizer makes action execution run under the pipeline (or action) role's policies.
func (b *InMemoryBackend) SetRoleAuthorizer(a roleauth.Authorizer) {
	b.mu.Lock("SetRoleAuthorizer")
	defer b.mu.Unlock()

	b.roleAuth = a
}

// roleAccess is the IAM action and resource a built-in action needs from its role.
type roleAccess struct {
	action   string
	resource string
}

// roleAccessFor maps AWS-owned actions to the permissions they exercise; ok is false when none is gated.
func (b *InMemoryBackend) roleAccessFor(region string, a Action) ([]roleAccess, bool) {
	id := a.ActionTypeID
	if id.Owner != actionOwnerAWS {
		return nil, false
	}

	if id.Category == actionCategoryDeploy && id.Provider == actionProviderCloudFormation {
		return cloudFormationAccess(b.accountID, region, a.Configuration), true
	}

	build, ok := roleAccessBuilders()[id.Category+"/"+id.Provider]
	if !ok {
		return nil, false
	}

	return []roleAccess{build(b.accountID, region, a.Configuration)}, true
}

// cloudFormationAccess is what a Deploy/CloudFormation ActionMode needs from the action role: the stack APIs the
// mode calls and iam:PassRole on the stack role.
func cloudFormationAccess(account, region string, cfg map[string]string) []roleAccess {
	stack := arn.Build("cloudformation", region, account, "stack/"+cfg["StackName"]+"/*")

	var actions []string

	switch cfg["ActionMode"] {
	case cfnModeCreateUpdate:
		actions = []string{"CreateStack", "UpdateStack", "DescribeStacks"}
	case cfnModeReplaceOnFailure:
		actions = []string{"CreateStack", "UpdateStack", "DescribeStacks", "DeleteStack"}
	case cfnModeDeleteOnly:
		actions = []string{"DeleteStack"}
	case cfnModeChangeSetReplace:
		actions = []string{"CreateChangeSet", "DeleteChangeSet"}
	case cfnModeChangeSetExecute:
		actions = []string{"ExecuteChangeSet"}
	}

	out := make([]roleAccess, 0, len(actions)+1)
	for _, a := range actions {
		out = append(out, roleAccess{"cloudformation:" + a, stack})
	}

	if passed := cfg["RoleArn"]; passed != "" {
		out = append(out, roleAccess{"iam:PassRole", passed})
	}

	return out
}

type roleAccessBuilder func(account, region string, cfg map[string]string) roleAccess

func roleAccessBuilders() map[string]roleAccessBuilder {
	return map[string]roleAccessBuilder{
		actionCategorySource + "/" + actionProviderS3: func(_, _ string, cfg map[string]string) roleAccess {
			return roleAccess{"s3:GetObject", arn.BuildS3(cfg[configKeyS3Bucket] + "/" + cfg[configKeyS3Key])}
		},
		actionCategoryDeploy + "/" + actionProviderS3: func(_, _ string, cfg map[string]string) roleAccess {
			return roleAccess{"s3:PutObject", arn.BuildS3(cfg[configKeyBucketName] + "/" + cfg[configKeyObjectKey])}
		},
		"Build/" + actionProviderCodeBuild: func(account, region string, cfg map[string]string) roleAccess {
			return roleAccess{
				"codebuild:StartBuild", arn.Build("codebuild", region, account, "project/"+cfg[configKeyProjectName]),
			}
		},
		"Invoke/" + actionProviderLambda: func(account, region string, cfg map[string]string) roleAccess {
			return roleAccess{
				"lambda:InvokeFunction", arn.Build("lambda", region, account, "function:"+cfg[configKeyFunctionName]),
			}
		},
		actionCategoryDeploy + "/" + actionProviderCodeDeploy: func(
			account, region string, cfg map[string]string,
		) roleAccess {
			return roleAccess{
				"codedeploy:CreateDeployment",
				arn.Build("codedeploy", region, account, "application:"+cfg[configKeyApplicationName]),
			}
		},
		actionCategoryDeploy + "/" + actionProviderECS: func(account, region string, cfg map[string]string) roleAccess {
			return roleAccess{
				"ecs:UpdateService",
				arn.Build("ecs", region, account, "service/"+cfg[configKeyECSCluster]+"/"+cfg[configKeyECSService]),
			}
		},
		actionCategorySource + "/" + actionProviderECR: func(account, region string, cfg map[string]string) roleAccess {
			return roleAccess{
				"ecr:DescribeImages", arn.Build("ecr", region, account, "repository/"+cfg["RepositoryName"]),
			}
		},
		actionCategorySource + "/" + actionProviderCodeCommit: func(
			account, region string, cfg map[string]string,
		) roleAccess {
			return roleAccess{"codecommit:GetBranch", arn.Build("codecommit", region, account, cfg["RepositoryName"])}
		},
	}
}

// roleDenied fails ae with a PermissionError when the action's role may not run it. Callers hold b.mu.
func (b *InMemoryBackend) roleDenied(region, pipelineName string, action Action, ae *ActionExecution) bool {
	if b.roleAuth == nil {
		return false
	}

	needs, gated := b.roleAccessFor(region, action)
	if !gated {
		return false
	}

	roleArn := action.RoleArn
	if roleArn == "" {
		roleArn = b.pipelineOf(region, pipelineName).Declaration.RoleArn
	}

	for _, need := range needs {
		err := b.roleAuth.AuthorizeRole(roleauth.PrincipalPipeline, roleArn, need.action, need.resource)

		switch {
		case err == nil:
			continue
		case errors.Is(err, roleauth.ErrNotAssumable):
			failActionf(
				ae,
				failurePermissionError,
				"CodePipeline is not authorized to perform AssumeRole on role %s",
				roleArn,
			)
		default:
			failActionf(ae, failurePermissionError, "The provided role %s does not have the %s permission on %s",
				roleArn, need.action, need.resource)
		}

		return true
	}

	return false
}
