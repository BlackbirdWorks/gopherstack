package compute

import (
	"context"
	"fmt"

	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	codebuildbackend "github.com/blackbirdworks/gopherstack/services/codebuild"
	codedeploybackend "github.com/blackbirdworks/gopherstack/services/codedeploy"
	codepipelinebackend "github.com/blackbirdworks/gopherstack/services/codepipeline"
	lambdabackend "github.com/blackbirdworks/gopherstack/services/lambda"
	s3backend "github.com/blackbirdworks/gopherstack/services/s3"
)

// wireCodePipelineCodeBuild connects the CodePipeline backend to CodeBuild so
// a Build/CodeBuild action's ProjectName actually starts a build and fails
// the action when the project doesn't exist, instead of every non-Approval
// action being marked Succeeded unconditionally with no cross-service call
// at all (gopherstack-cb9l). codebuild.InMemoryBackend's StartBuild takes a
// codebuild-specific StartBuildConfig, so codepipelineCodeBuildAdapter
// supplies the zero value CodePipeline's Build action has no per-run
// overrides for.
func wireCodePipelineCodeBuild(codepipelineReg, codebuildReg service.Registerable) {
	cpH, ok := codepipelineReg.(*codepipelinebackend.Handler)
	if !ok {
		return
	}

	cbH, cbOk := codebuildReg.(*codebuildbackend.Handler)
	if !cbOk {
		return
	}

	cpH.Backend.SetCodeBuildBackend(&codepipelineCodeBuildAdapter{handler: cbH})
}

// codepipelineCodeBuildAdapter adapts the CodeBuild backend to the
// codepipeline.CodeBuildStarter interface.
type codepipelineCodeBuildAdapter struct {
	handler *codebuildbackend.Handler
}

func (a *codepipelineCodeBuildAdapter) StartBuild(ctx context.Context, projectName string) error {
	_, err := a.handler.BackendFor(awsmeta.Region(ctx)).StartBuild(projectName, codebuildbackend.StartBuildConfig{})

	return err
}

func (a *codepipelineCodeBuildAdapter) RunBuild(
	ctx context.Context, req codepipelinebackend.BuildRequest,
) (string, error) {
	build, err := a.handler.BackendFor(awsmeta.Region(ctx)).
		StartBuild(req.ProjectName, codebuildbackend.StartBuildConfig{
			SourceLocationOverride: req.SourceLocation,
			BuildspecOverride:      req.BuildspecOverride,
		})
	if err != nil {
		return "", err
	}

	return build.ID, nil
}

func (a *codepipelineCodeBuildAdapter) BuildStatus(ctx context.Context, buildID string) (string, error) {
	builds, _ := a.handler.BackendFor(awsmeta.Region(ctx)).BatchGetBuilds([]string{buildID})
	if len(builds) == 0 {
		return "", fmt.Errorf("%w: build %s not found", codebuildbackend.ErrNotFound, buildID)
	}

	return builds[0].BuildStatus, nil
}

func (a *codepipelineCodeBuildAdapter) BuildExportedVariables(
	ctx context.Context, buildID string,
) (map[string]string, error) {
	builds, _ := a.handler.BackendFor(awsmeta.Region(ctx)).BatchGetBuilds([]string{buildID})
	if len(builds) == 0 {
		return nil, fmt.Errorf("%w: build %s not found", codebuildbackend.ErrNotFound, buildID)
	}

	vars := make(map[string]string, len(builds[0].ExportedEnvironmentVariables))
	for _, v := range builds[0].ExportedEnvironmentVariables {
		vars[v.Name] = v.Value
	}

	return vars, nil
}

// wireCodePipelineS3 gives CodePipeline S3 for Source/S3 and Deploy/S3 actions and the
// artifact store. s3.InMemoryBackend satisfies codepipeline.ArtifactS3 directly.
func wireCodePipelineS3(codepipelineReg, s3Reg service.Registerable) {
	cpH, ok := codepipelineReg.(*codepipelinebackend.Handler)
	if !ok {
		return
	}

	s3H, s3Ok := s3Reg.(*s3backend.S3Handler)
	if !s3Ok {
		return
	}

	s3Bk, s3BkOk := s3H.Backend.(*s3backend.InMemoryBackend)
	if !s3BkOk {
		return
	}

	cpH.Backend.SetArtifactS3(s3Bk)
}

// wireCodePipelineLambda connects the CodePipeline backend to Lambda so an
// Invoke/Lambda action's FunctionName is actually invoked and fails the
// action on an invocation error, instead of every non-Approval action being
// marked Succeeded unconditionally with no cross-service call at all
// (gopherstack-cb9l). lambda.InMemoryBackend's InvokeFunction already
// satisfies codepipeline.LambdaInvoker directly (InvocationType is aliased
// to string), so no adapter is needed.
func wireCodePipelineLambda(codepipelineReg, lambdaReg service.Registerable) {
	cpH, ok := codepipelineReg.(*codepipelinebackend.Handler)
	if !ok {
		return
	}

	lambdaH, lambdaOk := lambdaReg.(*lambdabackend.Handler)
	if !lambdaOk {
		return
	}

	lambdaBk, bkOk := lambdaH.Backend.(*lambdabackend.InMemoryBackend)
	if !bkOk {
		return
	}

	cpH.Backend.SetLambdaBackend(lambdaBk)
}

// wireCodePipelineCodeDeploy connects the CodePipeline backend to CodeDeploy
// so a Deploy/CodeDeploy action's ApplicationName/DeploymentGroupName
// actually starts a deployment and fails the action when either doesn't
// exist, instead of every non-Approval action being marked Succeeded
// unconditionally with no cross-service call at all (gopherstack-cb9l).
// codedeploy.InMemoryBackend's CreateDeployment takes a codedeploy-specific
// DeploymentOptions and returns a *Deployment, so
// codepipelineCodeDeployAdapter supplies the zero value CodePipeline's
// Deploy action has no per-run overrides for and discards the deployment
// record.
func wireCodePipelineCodeDeploy(codepipelineReg, codeDeployReg service.Registerable) {
	cpH, ok := codepipelineReg.(*codepipelinebackend.Handler)
	if !ok {
		return
	}

	cdH, cdOk := codeDeployReg.(*codedeploybackend.Handler)
	if !cdOk {
		return
	}

	cpH.Backend.SetCodeDeployBackend(&codepipelineCodeDeployAdapter{handler: cdH})
}

// codepipelineCodeDeployAdapter adapts the CodeDeploy backend to the
// codepipeline.CodeDeployStarter interface.
type codepipelineCodeDeployAdapter struct {
	handler *codedeploybackend.Handler
}

func (a *codepipelineCodeDeployAdapter) CreateDeployment(
	ctx context.Context, applicationName, deploymentGroupName string,
) error {
	_, err := a.handler.BackendFor(awsmeta.Region(ctx)).CreateDeployment(
		applicationName, deploymentGroupName, codedeploybackend.DeploymentOptions{})

	return err
}

// WireCodePipelineBackends wires CodePipeline actions to CodeBuild, Lambda, CodeDeploy, S3 and more.
func WireCodePipelineBackends(byName map[string]service.Registerable) {
	wireCodePipelineCodeBuild(byName["CodePipeline"], byName["CodeBuild"])
	wireCodePipelineLambda(byName["CodePipeline"], byName["Lambda"])
	wireCodePipelineCodeDeploy(byName["CodePipeline"], byName["CodeDeploy"])
	wireCodePipelineS3(byName["CodePipeline"], byName["S3"])
	wireCodePipelineActionBackends(byName)
}
