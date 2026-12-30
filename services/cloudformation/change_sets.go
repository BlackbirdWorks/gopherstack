package cloudformation

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/google/uuid"

	"github.com/blackbirdworks/gopherstack/pkgs/arn"
	"github.com/blackbirdworks/gopherstack/pkgs/page"
)

// CreateChangeSetOptions groups CreateChangeSet's optional fields beyond
// name/template/params/capabilities/tags.
type CreateChangeSetOptions struct {
	// ChangeSetType mirrors CreateChangeSetInput.ChangeSetType
	// (api_op_CreateChangeSet.go): "" defers to this backend's existing
	// stack-existence inference (CREATE if the stack doesn't exist, UPDATE
	// if it does); an explicit CREATE/UPDATE that conflicts with reality is
	// rejected (ErrChangeSetTypeMismatch); IMPORT is rejected outright
	// (ErrChangeSetTypeUnsupported -- no resources-to-import machinery
	// exists in this backend).
	ChangeSetType string
	// ResourceTypes/DisableValidation mirror CreateChangeSetInput's own
	// fields (api_op_CreateChangeSet.go:192,254); stored on the ChangeSet
	// and applied when ExecuteChangeSet calls CreateStack/UpdateStack,
	// same as Capabilities.
	RollbackConfiguration *RollbackConfiguration
	RoleARN               string
	ResourceTypes         []string
	NotificationARNs      []string
	DisableValidation     bool
	IncludeNestedStacks   bool
}

// CreateChangeSet creates a change set for a stack.
func (b *InMemoryBackend) CreateChangeSet(
	ctx context.Context,
	stackName, changeSetName, templateBody, description string,
	params []Parameter,
	capabilities []string,
	tags []Tag,
	opts CreateChangeSetOptions,
) (*ChangeSet, error) {
	b.mu.Lock("CreateChangeSet")
	defer b.mu.Unlock()

	if b.changeSets[stackName] == nil {
		b.changeSets[stackName] = make(map[string]*ChangeSet)
	}

	if _, exists := b.changeSets[stackName][changeSetName]; exists {
		return nil, ErrChangeSetExists
	}

	if err := validateTemplateStructure(templateBody, b.typeCheckLocked(opts.DisableValidation)); err != nil {
		return nil, err
	}

	stack, changeSetType, typeErr := b.changeSetTargetLocked(stackName, templateBody, params, capabilities, tags, opts)
	if typeErr != nil {
		return nil, typeErr
	}

	csID := uuid.New().String()
	stackID := ""

	if stack != nil {
		stackID = stack.StackID
	}

	cs := &ChangeSet{
		ChangeSetID: arn.Build(
			"cloudformation",
			b.region,
			b.accountID,
			"changeSet/"+changeSetName+"/"+csID,
		),
		ChangeSetName:   changeSetName,
		StackID:         stackID,
		StackName:       stackName,
		Status:          statusCreateComplete,
		ExecutionStatus: executionStatusAvailable,
		ChangeSetType:   changeSetType,
		Description:     description,
		CreationTime:    time.Now(),
		TemplateBody:    templateBody,
		Parameters:      params,
		Capabilities:    capabilities,
		Tags:            tags,

		ResourceTypes:         opts.ResourceTypes,
		DisableValidation:     opts.DisableValidation,
		NotificationARNs:      opts.NotificationARNs,
		RoleARN:               opts.RoleARN,
		RollbackConfiguration: opts.RollbackConfiguration,
		IncludeNestedStacks:   opts.IncludeNestedStacks,
	}

	if _, perr := ParseTemplate(templateBody); perr != nil && templateBody != "" {
		cs.Status = cfnStatusFailed
		cs.StatusReason = perr.Error()
		cs.ExecutionStatus = executionStatusUnavailable
		b.changeSets[stackName][changeSetName] = cs

		return cs, nil
	}

	if changeSetType == changeSetTypeCreate {
		stack = nil
	}

	cs.Changes = b.computeChanges(templateBody, stack, params)

	if opts.IncludeNestedStacks {
		if err := b.createNestedChangeSetsLocked(ctx, cs, stack, 0); err != nil {
			cs.Status = cfnStatusFailed
			cs.StatusReason = err.Error()
			cs.ExecutionStatus = executionStatusUnavailable
			b.changeSets[stackName][changeSetName] = cs

			return cs, nil
		}
	}

	// AWS marks a change set with no actual changes as FAILED / UNAVAILABLE so
	// it cannot be executed; only a change set that contains changes is
	// AVAILABLE for execution.
	if len(cs.Changes) == 0 {
		cs.Status = cfnStatusFailed
		cs.StatusReason = "The submitted information didn't contain changes. " +
			"Submit different information to create a change set."
		cs.ExecutionStatus = executionStatusUnavailable
	}

	b.changeSets[stackName][changeSetName] = cs

	return cs, nil
}

// changeSetTypeCreate/changeSetTypeUpdate/changeSetTypeImport are
// CreateChangeSetInput.ChangeSetType's three documented enum values
// (api_op_CreateChangeSet.go).
const (
	changeSetTypeCreate = "CREATE"
	changeSetTypeUpdate = "UPDATE"
	changeSetTypeImport = "IMPORT"
)

// resolveChangeSetType validates the requested ChangeSetType against whether
// the target stack actually exists, returning the effective type to store on
// the ChangeSet. An empty requested type falls back to the existing
// stack-existence inference (CREATE/UPDATE); IMPORT is always rejected.
func resolveChangeSetType(requested string, stackExists bool) (string, error) {
	switch requested {
	case "":
		if stackExists {
			return changeSetTypeUpdate, nil
		}

		return changeSetTypeCreate, nil
	case changeSetTypeCreate:
		if stackExists {
			return "", fmt.Errorf("%w: CREATE specified but the stack already exists", ErrChangeSetTypeMismatch)
		}

		return changeSetTypeCreate, nil
	case changeSetTypeUpdate:
		if !stackExists {
			return "", fmt.Errorf("%w: UPDATE specified but the stack does not exist", ErrChangeSetTypeMismatch)
		}

		return changeSetTypeUpdate, nil
	case changeSetTypeImport:
		return "", ErrChangeSetTypeUnsupported
	default:
		return "", fmt.Errorf("%w: ChangeSetType must be CREATE, UPDATE or IMPORT", ErrChangeSetTypeMismatch)
	}
}

// computeChanges computes the change set diff from a template body against an
// existing stack. It reports Add for new resources, Remove for resources dropped
// from the template, and Modify (with property-level Details, Scope and a
// Replacement flag) for resources whose type or properties changed. Pre-existing
// resources that are unchanged are omitted entirely, matching AWS.
func (b *InMemoryBackend) computeChanges(templateBody string, stack *Stack, params []Parameter) []Change {
	if templateBody == "" {
		return nil
	}

	newTmpl, err := ParseTemplate(templateBody)
	if err != nil {
		return nil
	}

	pruneConditional(newTmpl, ResolveParameters(newTmpl, params))

	// CREATE change set: no prior stack, so every resource is an Add.
	if stack == nil {
		return addChangesForTemplate(newTmpl)
	}

	var oldTmpl *Template
	if stack.TemplateBody != "" {
		oldTmpl, _ = ParseTemplate(stack.TemplateBody)
		if oldTmpl != nil {
			pruneConditional(oldTmpl, ResolveParameters(oldTmpl, stack.Parameters))
		}
	}

	return diffTemplates(oldTmpl, newTmpl, b.resources[stack.StackID])
}

// resolveChangeSetLocked finds a change set by name (within stackName) or by
// change set ARN. AWS accepts either in ChangeSetName, and the AWS CLI's
// deploy waiter passes the ARN. Callers hold b.mu.
func (b *InMemoryBackend) resolveChangeSetLocked(stackName, nameOrARN string) (string, string, *ChangeSet) {
	if cs, ok := b.changeSets[stackName][nameOrARN]; ok {
		return stackName, nameOrARN, cs
	}

	for stack, csMap := range b.changeSets {
		for name, cs := range csMap {
			if cs.ChangeSetID == nameOrARN {
				return stack, name, cs
			}
		}
	}

	return "", "", nil
}

// DescribeChangeSet returns details for a change set.
func (b *InMemoryBackend) DescribeChangeSet(stackName, changeSetName string) (*ChangeSet, error) {
	b.mu.RLock("DescribeChangeSet")
	defer b.mu.RUnlock()

	_, _, cs := b.resolveChangeSetLocked(stackName, changeSetName)
	if cs == nil {
		return nil, ErrChangeSetNotFound
	}

	return cs, nil
}

// GetChangeSetTemplate returns the template stored on a change set, addressed by name (with stackName) or by ARN.
func (b *InMemoryBackend) GetChangeSetTemplate(stackName, changeSetName string) (string, error) {
	b.mu.RLock("GetChangeSetTemplate")
	defer b.mu.RUnlock()

	if cs, ok := b.changeSets[stackName][changeSetName]; ok {
		return cs.TemplateBody, nil
	}

	for _, csMap := range b.changeSets {
		for _, cs := range csMap {
			if cs.ChangeSetID == changeSetName {
				return cs.TemplateBody, nil
			}
		}
	}

	return "", ErrChangeSetNotFound
}

// ExecuteChangeSet applies a change set to a stack. Only a change set whose
// ExecutionStatus is AVAILABLE can be executed — e.g. a change set created with
// no actual changes is FAILED/UNAVAILABLE and AWS rejects execution of it with
// InvalidChangeSetStatus. On success AWS deletes every other change set of the
// stack, since none remain valid against the updated template; the executed one
// stays describable and moves EXECUTE_IN_PROGRESS -> EXECUTE_COMPLETE as the
// stack operation it started settles.
func (b *InMemoryBackend) ExecuteChangeSet(
	ctx context.Context,
	stackName, changeSetName string,
	disableRollback, retainExceptOnCreate bool,
) error {
	var cs *ChangeSet
	lockErr := func() error {
		b.mu.Lock("ExecuteChangeSet")
		defer b.mu.Unlock()

		stackName, changeSetName, cs = b.resolveChangeSetLocked(stackName, changeSetName)
		if cs == nil {
			return ErrChangeSetNotFound
		}
		if cs.ExecutionStatus != executionStatusAvailable {
			return fmt.Errorf(
				"%w: ChangeSet [%s] cannot be executed in its current status of %s",
				ErrChangeSetNotExecutable, changeSetName, cs.ExecutionStatus,
			)
		}
		if cs.ParentChangeSetID != "" {
			return fmt.Errorf(
				"%w: ChangeSet [%s] is a nested change set; execute its root change set",
				ErrChangeSetNotExecutable, changeSetName,
			)
		}

		cs.ExecutionStatus = executionStatusInProgress

		for _, nested := range b.nestedChangeSetsLocked(cs.ChangeSetID) {
			nested.ExecutionStatus = executionStatusInProgress
		}

		return nil
	}()
	if lockErr != nil {
		return lockErr
	}

	opts := StackOptions{
		Capabilities:          cs.Capabilities,
		Tags:                  cs.Tags,
		NotificationARNs:      cs.NotificationARNs,
		RoleARN:               cs.RoleARN,
		RollbackConfiguration: cs.RollbackConfiguration,
		DisableRollback:       disableRollback,
		RetainExceptOnCreate:  retainExceptOnCreate,
		ResourceTypes:         cs.ResourceTypes,
		DisableValidation:     cs.DisableValidation,
	}

	var execErr error
	if cs.ChangeSetType == changeSetTypeCreate {
		_, execErr = b.createStack(ctx, stackName, cs.TemplateBody, cs.Parameters, opts, true)
	} else {
		_, execErr = b.updateStack(ctx, stackName, cs.TemplateBody, cs.Parameters, opts, true)
	}

	b.mu.Lock("ExecuteChangeSet")
	defer b.mu.Unlock()

	if execErr != nil {
		if cs2, ok2 := b.changeSets[stackName][changeSetName]; ok2 {
			cs2.ExecutionStatus = executionStatusFailed
		}

		return execErr
	}

	for name := range b.changeSets[stackName] {
		if name != changeSetName {
			delete(b.changeSets[stackName], name)
		}
	}

	if stack, ok := b.resolveStack(stackName); ok {
		b.settleChangeSetsLocked(stack)
	}

	return nil
}

// DeleteChangeSet removes a change set.
func (b *InMemoryBackend) DeleteChangeSet(stackName, changeSetName string) error {
	b.mu.Lock("DeleteChangeSet")
	defer b.mu.Unlock()

	stackName, changeSetName, cs := b.resolveChangeSetLocked(stackName, changeSetName)
	if cs == nil {
		return ErrChangeSetNotFound
	}
	delete(b.changeSets[stackName], changeSetName)
	b.deleteNestedChangeSetsLocked(cs.ChangeSetID)

	return nil
}

// ListChangeSets returns paginated summaries of change sets for a stack.
func (b *InMemoryBackend) ListChangeSets(
	stackName, nextToken string,
) (page.Page[ChangeSetSummary], error) {
	b.mu.RLock("ListChangeSets")
	defer b.mu.RUnlock()

	csMap := b.changeSets[stackName]
	summaries := make([]ChangeSetSummary, 0, len(csMap))
	for _, cs := range csMap {
		summaries = append(summaries, ChangeSetSummary{
			ChangeSetID:     cs.ChangeSetID,
			ChangeSetName:   cs.ChangeSetName,
			StackID:         cs.StackID,
			StackName:       cs.StackName,
			Status:          cs.Status,
			StatusReason:    cs.StatusReason,
			ExecutionStatus: cs.ExecutionStatus,
			CreationTime:    cs.CreationTime,
			Description:     cs.Description,

			ParentChangeSetID:   cs.ParentChangeSetID,
			RootChangeSetID:     cs.RootChangeSetID,
			IncludeNestedStacks: cs.IncludeNestedStacks,
		})
	}

	sort.Slice(
		summaries,
		func(i, j int) bool { return summaries[i].ChangeSetName < summaries[j].ChangeSetName },
	)

	return page.New(summaries, nextToken, 0, cfnDefaultPageSize), nil
}

// createReviewStack registers the REVIEW_IN_PROGRESS stack a CREATE change set
// creates; ExecuteChangeSet later provisions it under the same StackId.
func (b *InMemoryBackend) createReviewStack(
	name, templateBody string,
	params []Parameter,
	capabilities []string,
	tags []Tag,
	opts CreateChangeSetOptions,
) *Stack {
	stackARN := b.buildStackARN(name, uuid.New().String())
	stack := &Stack{
		StackID:          stackARN,
		StackName:        name,
		StackStatus:      statusReviewInProgress,
		CreationTime:     time.Now(),
		Parameters:       params,
		Tags:             tags,
		TemplateBody:     templateBody,
		Capabilities:     capabilities,
		NotificationARNs: opts.NotificationARNs,
		RoleARN:          opts.RoleARN,
	}

	b.stacks.Put(stack)
	b.stackIDIndex[stackARN] = name
	b.events[stackARN] = nil
	b.resources[stackARN] = make(map[string]*StackResource)
	b.addEvent(stackARN, name, name, stackARN, cfnStackType, statusReviewInProgress, reasonUserInitiated)

	return stack
}

// changeSetTargetLocked resolves the stack a change set targets and its
// effective type; a CREATE change set registers the REVIEW_IN_PROGRESS stack.
func (b *InMemoryBackend) changeSetTargetLocked(
	stackName, templateBody string,
	params []Parameter,
	capabilities []string,
	tags []Tag,
	opts CreateChangeSetOptions,
) (*Stack, string, error) {
	stack, _ := b.resolveStack(stackName)
	if stack != nil && stack.StackStatus == statusDeleteComplete {
		stack = nil
	}

	inReview := stack != nil && stack.StackStatus == statusReviewInProgress

	changeSetType, err := resolveChangeSetType(opts.ChangeSetType, stack != nil && !inReview)
	if err != nil {
		return nil, "", err
	}

	if changeSetType == changeSetTypeCreate && stack == nil {
		stack = b.createReviewStack(stackName, templateBody, params, capabilities, tags, opts)
	}

	return stack, changeSetType, nil
}
