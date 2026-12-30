package codepipeline

import (
	"context"
	"fmt"
	"maps"
	"time"

	"github.com/google/uuid"

	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
)

// findStage returns a pointer into p.Declaration.Stages for the stage named
// stageName, or nil if no such stage exists.
func findStage(p *Pipeline, stageName string) *Stage {
	for i := range p.Declaration.Stages {
		if p.Declaration.Stages[i].Name == stageName {
			return &p.Declaration.Stages[i]
		}
	}

	return nil
}

// findAction returns a pointer into stage.Actions for the action named
// actionName, or nil if no such action exists.
func findAction(stage *Stage, actionName string) *Action {
	for i := range stage.Actions {
		if stage.Actions[i].Name == actionName {
			return &stage.Actions[i]
		}
	}

	return nil
}

// runPipelineActions advances exec from wherever its existing action-execution
// records leave off, executing every action in declaration order,
// synchronously and instantaneously, with two exceptions: a stage whose
// inbound transition is disabled (DisableStageTransition, pipeline_state.go)
// is not entered, and a stage whose outbound transition is disabled blocks
// once its own actions have all succeeded, before the next stage starts --
// both mirroring the transient wait a real AWS client observes until
// EnableStageTransition resumes the run (see EnableStageTransition,
// pipeline_state.go). The other exception is the first unresolved
// Approval-category action, which gates the run the same way: it is recorded
// InProgress with a freshly generated approval token and processing stops
// there, resumed via PutApprovalResult (approvals.go). RetryStageExecution
// and RollbackStage (pipeline_state.go) also call this after resetting the
// action-execution records they mutate, so a resumed run picks up exactly
// where the reset left it.
//
// exec.Status is left at statusInProgress if a gate is hit, statusFailed if
// a previously-recorded Failed action is encountered (a rejected approval
// that was never retried -- the stage is broken and processing does not
// continue past it, matching real AWS's stage-scoped failure semantics), or
// statusSucceeded once every action in the pipeline has succeeded. Callers
// must hold b.mu.Lock.
func (b *InMemoryBackend) runPipelineActions(region string, p *Pipeline, exec *PipelineExecution) {
	actionExecs := b.actionExecutionsStore(region)
	byKey := indexActionExecutions(actionExecs[p.Declaration.Name], exec.PipelineExecutionID)

	for i, stage := range p.Declaration.Stages {
		if !b.runStage(region, p, exec, byKey, stage, i == len(p.Declaration.Stages)-1) {
			return
		}
	}

	exec.Status = statusSucceeded
	exec.StatusSummary = ""
}

// runStage drives one stage and reports whether the execution may proceed to the next one. When it
// returns false, exec.Status already holds InProgress (gated) or Failed.
func (b *InMemoryBackend) runStage(
	region string, p *Pipeline, exec *PipelineExecution, byKey map[string]*ActionExecution, stage Stage, last bool,
) bool {
	if !stageStarted(byKey, stage) {
		if b.stageTransitionDisabled(region, p.Declaration.Name, stage.Name, transitionTypeInbound) {
			exec.Status = statusInProgress

			return false
		}

		skip, halt := b.enterStage(region, p, exec, stage)
		if halt {
			return false
		}

		if skip {
			return true
		}
	}

	if !b.runStageActions(region, p, exec, byKey, stage) {
		return false
	}

	if b.succeedStage(region, p, exec, stage) {
		return false
	}

	// The last stage has no next stage for a disabled outbound transition to block.
	if !last && b.stageTransitionDisabled(region, p.Declaration.Name, stage.Name, transitionTypeOutbound) {
		exec.Status = statusInProgress

		return false
	}

	return true
}

// runStageActions runs the stage's actions in order, applying failure handling when one fails. It reports
// whether every action succeeded.
func (b *InMemoryBackend) runStageActions(
	region string, p *Pipeline, exec *PipelineExecution, byKey map[string]*ActionExecution, stage Stage,
) bool {
	for _, action := range stage.Actions {
		status, done := resolvedActionStatus(byKey, stage.Name, action.Name)
		if !done {
			status = b.runOneAction(region, p.Declaration.Name, exec.PipelineExecutionID, stage.Name, action).Status
		}

		switch status {
		case statusSucceeded:
			continue
		case statusInProgress:
			exec.Status = statusInProgress

			return false
		}

		if status == statusFailed && b.failStage(region, p, exec, stage) {
			clear(byKey)
			maps.Copy(byKey, indexActionExecutions(
				b.actionExecutionsStore(region)[p.Declaration.Name], exec.PipelineExecutionID,
			))

			return b.runStageActions(region, p, exec, byKey, stage)
		}

		failExecution(exec, fmt.Sprintf("Action %s in stage %s failed", action.Name, stage.Name))

		return false
	}

	return true
}

// stageStarted reports whether any action in stage already has a recorded
// action execution for this run, i.e. whether the run has already entered
// the stage. Used to scope the inbound-transition gate to stages not yet
// entered -- disabling a transition does not retroactively interrupt a stage
// already in progress, matching real AWS.
func stageStarted(byKey map[string]*ActionExecution, stage Stage) bool {
	for _, action := range stage.Actions {
		if _, ok := byKey[stage.Name+"/"+action.Name]; ok {
			return true
		}
	}

	return false
}

// indexActionExecutions builds a "stageName/actionName" lookup of the action
// executions already recorded for executionID, so runPipelineActions can
// resume from wherever a prior pass (or a retry/rollback reset) left off.
func indexActionExecutions(all []*ActionExecution, executionID string) map[string]*ActionExecution {
	byKey := make(map[string]*ActionExecution, len(all))

	for _, ae := range all {
		if ae.PipelineExecutionID == executionID {
			byKey[ae.StageName+"/"+ae.ActionName] = ae
		}
	}

	return byKey
}

// resolvedActionStatus reports the status of an already-recorded action
// execution for stageName/actionName, if one exists.
func resolvedActionStatus(byKey map[string]*ActionExecution, stageName, actionName string) (string, bool) {
	ae, ok := byKey[stageName+"/"+actionName]
	if !ok {
		return "", false
	}

	return ae.Status, true
}

// runOneAction records and executes a single action: Approval-category
// actions gate the run (InProgress + a fresh token); a built-in Build/
// CodeBuild, Invoke/Lambda, or Deploy/CodeDeploy action calls its wired
// backend and fails the action if that call does (runCodeBuildAction/
// runLambdaAction/runCodeDeployAction); other AWS-owned providers are
// dispatched by runBuiltinAction, which fails what the emulator does not
// implement. Non-AWS non-job-worker actions and the legacy providers when
// unwired complete immediately (Succeeded). Callers must hold b.mu.Lock.
func (b *InMemoryBackend) runOneAction(
	region, pipelineName, executionID, stageName string,
	action Action,
) *ActionExecution {
	now := time.Now().UTC()
	action = b.resolveActionConfiguration(region, pipelineName, executionID, action)

	ae := &ActionExecution{
		PipelineExecutionID: executionID,
		ActionExecutionID:   uuid.NewString(),
		StageName:           stageName,
		ActionName:          action.Name,
		Status:              statusSucceeded,
		StartTime:           now,
		LastUpdateTime:      now,
	}

	switch {
	case b.roleDenied(region, pipelineName, action, ae):
	case action.ActionTypeID.Category == actionCategoryApproval:
		ae.Status = statusInProgress
		ae.Token = uuid.NewString()
	case isJobWorkerAction(action):
		ae.Status = statusInProgress

		b.queueActionJobLocked(region, pipelineName, ae, action, "")
	case isBuiltinAction(action, actionProviderCodeBuild) && b.codeBuildBackend != nil:
		b.runCodeBuildAction(b.regionContext(region), b.pipelineOf(region, pipelineName), executionID, action, ae)
	case b.artifactS3 != nil && isS3SourceAction(action):
		b.runS3SourceAction(b.regionContext(region), b.pipelineOf(region, pipelineName), executionID, action, ae)
	case b.artifactS3 != nil && isS3DeployAction(action):
		b.runS3DeployAction(b.regionContext(region), b.pipelineOf(region, pipelineName), executionID, action, ae)
	case isBuiltinAction(action, actionProviderLambda) && b.lambdaBackend != nil:
		ae.Status = b.runLambdaAction(b.regionContext(region), action)
	case isBuiltinAction(action, actionProviderCodeDeploy) && b.codeDeployBackend != nil:
		ae.Status = b.runCodeDeployAction(b.regionContext(region), action)
	case action.ActionTypeID.Owner == actionOwnerAWS:
		b.runBuiltinAction(region, b.pipelineOf(region, pipelineName), executionID, action, ae)
	}

	store := b.actionExecutionsStore(region)
	store[pipelineName] = append(store[pipelineName], ae)

	return ae
}

// isBuiltinAction reports whether action is the AWS-owned built-in action
// type identified by provider (e.g. "CodeBuild", "Lambda"), as opposed to a
// custom or third-party action type that happens to share the same category.
func isBuiltinAction(action Action, provider string) bool {
	return action.ActionTypeID.Owner == actionOwnerAWS && action.ActionTypeID.Provider == provider
}

// runLambdaAction synchronously invokes an Invoke/Lambda action's configured
// FunctionName. A missing FunctionName is left to succeed (nothing to call);
// an invocation error (e.g. the function does not exist) fails the action.
// This does not model real AWS's asynchronous PutJobSuccessResult/
// PutJobFailureResult callback protocol for this action type -- see
// PARITY.md.
func (b *InMemoryBackend) runLambdaAction(ctx context.Context, action Action) string {
	functionName := action.Configuration[configKeyFunctionName]
	if functionName == "" {
		return statusSucceeded
	}

	_, _, err := b.lambdaBackend.InvokeFunction(
		ctx, functionName, "RequestResponse", []byte("{}"),
	)
	if err != nil {
		return statusFailed
	}

	return statusSucceeded
}

// runCodeDeployAction starts a deployment for a Deploy/CodeDeploy action's
// configured ApplicationName/DeploymentGroupName. Either missing is left to
// succeed (nothing to call); an application or deployment group CreateDeployment
// can't find fails the action, matching real AWS's CreateDeployment
// ApplicationDoesNotExistException/DeploymentGroupDoesNotExistException. The
// emulator's CodeDeploy backend marks every accepted deployment Succeeded
// synchronously (no janitor phase to wait on, unlike CodeBuild), so
// acceptance and completion are the same event here.
func (b *InMemoryBackend) runCodeDeployAction(ctx context.Context, action Action) string {
	appName := action.Configuration[configKeyApplicationName]
	dgName := action.Configuration[configKeyDeploymentGroupName]

	if appName == "" || dgName == "" {
		return statusSucceeded
	}

	if err := b.codeDeployBackend.CreateDeployment(ctx, appName, dgName); err != nil {
		return statusFailed
	}

	return statusSucceeded
}

// regionContext carries the pipeline's region so cross-service calls reach that region's backend.
func (b *InMemoryBackend) regionContext(region string) context.Context {
	return b.regionContextFrom(context.Background(), region)
}

func (b *InMemoryBackend) regionContextFrom(ctx context.Context, region string) context.Context {
	return awsmeta.Set(ctx, &awsmeta.Metadata{Region: region, Account: b.accountID})
}

// resolveActionConfiguration substitutes #{...} references in the action's configuration values.
func (b *InMemoryBackend) resolveActionConfiguration(
	region, pipelineName, executionID string, action Action,
) Action {
	if len(action.Configuration) == 0 {
		return action
	}

	p, ok := b.pipelines.Get(regionKey(region, pipelineName))
	exec := findExecution(b.executionsStore(region)[pipelineName], executionID)

	if !ok || exec == nil {
		return action
	}

	resolve := b.referenceResolver(region, p, exec)
	cfg := make(map[string]string, len(action.Configuration))

	for k, v := range action.Configuration {
		cfg[k] = resolve(v)
	}

	action.Configuration = cfg

	return action
}
