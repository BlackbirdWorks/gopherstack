package cloudformation

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/blackbirdworks/gopherstack/pkgs/arn"
)

const maxNestedChangeSetDepth = 5

// createNestedChangeSetsLocked adds a nested change set for each nested stack resource the change set adds or
// modifies, and links it through ResourceChange.ChangeSetId.
func (b *InMemoryBackend) createNestedChangeSetsLocked(
	ctx context.Context, cs *ChangeSet, stack *Stack, depth int,
) error {
	if depth >= maxNestedChangeSetDepth || cs.TemplateBody == "" {
		return nil
	}

	tmpl, err := ParseTemplate(cs.TemplateBody)
	if err != nil {
		return err
	}

	resolved := ResolveParameters(tmpl, cs.Parameters)
	pruneConditional(tmpl, resolved)

	for i := range cs.Changes {
		rc := &cs.Changes[i].ResourceChange
		if rc.ResourceType != cfnStackType || (rc.Action != changeActionAdd && rc.Action != changeActionModify) {
			continue
		}

		res, ok := tmpl.Resources[rc.LogicalID]
		if !ok {
			continue
		}

		id, nerr := b.nestedChangeSetLocked(ctx, cs, stack, rc, res, resolved, depth)
		if nerr != nil {
			return nerr
		}

		rc.ChangeSetID = id
	}

	return nil
}

func (b *InMemoryBackend) nestedChangeSetLocked(
	ctx context.Context, parent *ChangeSet, parentStack *Stack, rc *ResourceChange,
	res TemplateResource, resolved map[string]string, depth int,
) (string, error) {
	body, _ := res.Properties["TemplateBody"].(string)
	if url, _ := res.Properties["TemplateURL"].(string); body == "" && url != "" {
		fetched, err := b.FetchS3URL(ctx, url)
		if err != nil {
			return "", err
		}

		body = fetched
	}

	params := resolveNestedParams(res.Properties, resolved)
	csType := changeSetTypeUpdate

	var child *Stack

	if rc.Action == changeActionModify && parentStack != nil {
		if r, ok := b.resources[parentStack.StackID][rc.LogicalID]; ok {
			child, _ = b.resolveStack(r.PhysicalID)
		}
	}

	var changes []Change

	if child == nil {
		if live, exists := b.stacks.Get(rc.LogicalID); exists && live.StackStatus != statusDeleteComplete {
			return "", fmt.Errorf("%w: nested stack %s", ErrStackAlreadyExists, rc.LogicalID)
		}

		csType = changeSetTypeCreate
		child = b.createReviewStack(rc.LogicalID, body, params, nil, nil, CreateChangeSetOptions{})
		child.ParentID = parent.StackID
		child.RootID = rootStackID(parentStack, parent.StackID)
		changes = b.computeChanges(body, nil, params)
	} else {
		changes = b.computeChanges(body, child, params)
	}

	if len(changes) == 0 {
		return "", nil
	}

	root := changeSetRootID(parent)
	nested := &ChangeSet{
		ChangeSetID: arn.Build(
			"cloudformation", b.region, b.accountID, "changeSet/"+parent.ChangeSetName+"/"+uuid.New().String(),
		),
		ChangeSetName:       parent.ChangeSetName,
		StackID:             child.StackID,
		StackName:           child.StackName,
		Status:              statusCreateComplete,
		ExecutionStatus:     executionStatusAvailable,
		ChangeSetType:       csType,
		CreationTime:        time.Now(),
		TemplateBody:        body,
		Parameters:          params,
		Changes:             changes,
		ParentChangeSetID:   parent.ChangeSetID,
		RootChangeSetID:     root,
		IncludeNestedStacks: true,
	}

	if b.changeSets[child.StackName] == nil {
		b.changeSets[child.StackName] = make(map[string]*ChangeSet)
	}

	if _, dup := b.changeSets[child.StackName][nested.ChangeSetName]; dup {
		return "", ErrChangeSetExists
	}

	b.changeSets[child.StackName][nested.ChangeSetName] = nested

	if err := b.createNestedChangeSetsLocked(ctx, nested, child, depth+1); err != nil {
		return "", err
	}

	return nested.ChangeSetID, nil
}

func changeSetRootID(cs *ChangeSet) string {
	if cs.RootChangeSetID != "" {
		return cs.RootChangeSetID
	}

	return cs.ChangeSetID
}

func rootStackID(parentStack *Stack, fallback string) string {
	if parentStack != nil && parentStack.RootID != "" {
		return parentStack.RootID
	}

	return fallback
}

// nestedChangeSetsLocked returns the change sets whose root is rootID.
func (b *InMemoryBackend) nestedChangeSetsLocked(rootID string) []*ChangeSet {
	var out []*ChangeSet

	for _, sets := range b.changeSets {
		for _, cs := range sets {
			if cs.RootChangeSetID == rootID {
				out = append(out, cs)
			}
		}
	}

	return out
}

func (b *InMemoryBackend) deleteNestedChangeSetsLocked(rootID string) {
	for _, nested := range b.nestedChangeSetsLocked(rootID) {
		delete(b.changeSets[nested.StackName], nested.ChangeSetName)

		child, ok := b.resolveStack(nested.StackID)
		if ok && child.StackStatus == statusReviewInProgress && nested.ChangeSetType == changeSetTypeCreate {
			b.stacks.Delete(child.StackName)
			delete(b.stackIDIndex, child.StackID)
			delete(b.resources, child.StackID)
			delete(b.events, child.StackID)
		}
	}
}
