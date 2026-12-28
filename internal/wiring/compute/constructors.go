package compute

import (
	codebuildbackend "github.com/blackbirdworks/gopherstack/services/codebuild"
	codedeploybackend "github.com/blackbirdworks/gopherstack/services/codedeploy"
	elbv2backend "github.com/blackbirdworks/gopherstack/services/elbv2"
)

// NewCodePipelineCodeBuild adapts a CodeBuild handler as CodePipeline's build backend.
func NewCodePipelineCodeBuild(handler *codebuildbackend.Handler) *codepipelineCodeBuildAdapter {
	return &codepipelineCodeBuildAdapter{handler: handler}
}

// NewCodePipelineCodeDeploy adapts a CodeDeploy handler as CodePipeline's deploy backend.
func NewCodePipelineCodeDeploy(handler *codedeploybackend.Handler) *codepipelineCodeDeployAdapter {
	return &codepipelineCodeDeployAdapter{handler: handler}
}

// NewECSELBv2Registrar adapts an ELBv2 handler as ECS's target registrar.
func NewECSELBv2Registrar(
	handler *elbv2backend.Handler, home *elbv2backend.InMemoryBackend,
) *ecsELBv2RegistrarAdapter {
	return &ecsELBv2RegistrarAdapter{elbv2TargetRegistrarAdapter{handler: handler, home: home}}
}
