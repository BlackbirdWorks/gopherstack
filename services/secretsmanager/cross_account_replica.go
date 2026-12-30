package secretsmanager

import (
	"context"
	"fmt"
	"strings"

	"github.com/blackbirdworks/gopherstack/pkgs/arn"
)

const (
	replicaRestrictionSameOrg        = "SameOrg"
	replicaRestrictionNoRestriction  = "NoRestriction"
	crossAccountStatusInSync         = "InSync"
	crossAccountStatusPending        = "Pending"
	crossAccountStatusDetached       = "Detached"
	crossAccountStatusFailed         = "Failed"
	awsManagedSecretsManagerKeyAlias = "alias/aws/secretsmanager"
)

// OrganizationMembership reports whether two accounts belong to the same organization.
type OrganizationMembership interface {
	SameOrganization(accountA, accountB string) bool
}

// SetOrganizationMembership wires the organization lookup used by AssociateCrossAccountReplica's SameOrg check.
func (b *InMemoryBackend) SetOrganizationMembership(m OrganizationMembership) {
	b.mu.Lock("SetOrganizationMembership")
	defer b.mu.Unlock()

	b.orgMembership = m
}

func (s *Secret) isCrossAccountReplica() bool {
	return s.CrossAccountPrimary != nil && s.CrossAccountPrimary.ReplicationStatus != crossAccountStatusDetached
}

type secretARNParts struct {
	Region, AccountID string
}

func parseSecretARN(secretARN string) (secretARNParts, error) {
	const fields = 6

	parts := strings.SplitN(secretARN, ":", fields)
	if len(parts) != fields || !arn.HasService(secretARN, "secretsmanager") || parts[3] == "" || parts[4] == "" ||
		!strings.HasPrefix(parts[5], "secret:") {
		return secretARNParts{}, fmt.Errorf(
			"%w: %q is not a Secrets Manager secret ARN",
			ErrInvalidParameter,
			secretARN,
		)
	}

	return secretARNParts{Region: parts[3], AccountID: parts[4]}, nil
}

func cloneCrossAccountPrimary(p *CrossAccountPrimaryType) *CrossAccountPrimaryType {
	if p == nil {
		return nil
	}

	cp := *p

	return &cp
}

// validateCrossAccountReplicaInput enforces CreateSecret's cross-account replica rules (api_op_CreateSecret.go).
func (b *InMemoryBackend) validateCrossAccountReplicaInput(scope string, input *CreateSecretInput) error {
	primary, err := parseSecretARN(input.CrossAccountPrimaryARN)
	if err != nil {
		return err
	}

	switch {
	case primary.AccountID == b.scopeAccount(scope):
		return fmt.Errorf("%w: CrossAccountPrimaryARN must name a secret in a different account", ErrInvalidParameter)
	case primary.Region != regionOfScope(scope):
		return fmt.Errorf("%w: the primary secret must be in the replica's Region", ErrInvalidParameter)
	case input.KmsKeyID == "" || input.KmsKeyID == awsManagedSecretsManagerKeyAlias:
		return fmt.Errorf("%w: a cross-account replica requires a customer managed KMS key in KmsKeyId",
			ErrInvalidParameter)
	case len(input.AddReplicaRegions) > 0 || input.Description != "" || input.SecretString != "" ||
		len(input.SecretBinary) > 0 || input.Type != "":
		return fmt.Errorf("%w: a cross-account replica can't include AddReplicaRegions, Description, "+
			"SecretBinary, SecretString, or Type", ErrInvalidParameter)
	}

	return nil
}

func (b *InMemoryBackend) findSecretByARNLocked(scope, secretARN string) *Secret {
	for _, s := range b.secretsInRegion(scope) {
		if s.ARN == secretARN {
			return s
		}
	}

	return nil
}

func (b *InMemoryBackend) checkReplicaRestriction(restriction, primaryAccount, replicaAccount string) error {
	switch restriction {
	case "", replicaRestrictionSameOrg:
		if b.orgMembership == nil || !b.orgMembership.SameOrganization(primaryAccount, replicaAccount) {
			return fmt.Errorf("%w: the replica account %s is not in the same organization as %s; use "+
				"ReplicaRestriction NoRestriction to allow it", ErrCrossAccountReplica, replicaAccount, primaryAccount)
		}
	case replicaRestrictionNoRestriction:
	default:
		return fmt.Errorf("%w: ReplicaRestriction %q is not valid", ErrInvalidParameter, restriction)
	}

	return nil
}

// AssociateCrossAccountReplica links a primary secret to its cross-account replica and replicates to it.
func (b *InMemoryBackend) AssociateCrossAccountReplica(
	ctx context.Context, input *AssociateCrossAccountReplicaInput,
) (*AssociateCrossAccountReplicaOutput, error) {
	replicaARN, err := parseSecretARN(input.CrossAccountReplicaARN)
	if err != nil {
		return nil, err
	}

	scope := b.scopeFor(ctx)

	b.mu.Lock("AssociateCrossAccountReplica")
	defer b.mu.Unlock()

	primary, err := b.crossAccountPrimaryLocked(scope, input.SecretID)
	if err != nil {
		return nil, err
	}

	primaryAccount := b.scopeAccount(scope)

	switch {
	case replicaARN.AccountID == primaryAccount:
		return nil, fmt.Errorf("%w: the replica secret must be in a different account", ErrInvalidParameter)
	case replicaARN.Region != regionOfScope(scope):
		return nil, fmt.Errorf("%w: the replica secret must be in the primary secret's Region", ErrInvalidParameter)
	}

	replica := b.findSecretByARNLocked(
		b.accountScope(replicaARN.AccountID, replicaARN.Region),
		input.CrossAccountReplicaARN,
	)
	if replica == nil || replica.DeletedDate != nil {
		return nil, ErrSecretNotFound
	}

	if replica.CrossAccountPrimary == nil || replica.CrossAccountPrimary.PrimarySecretARN != primary.ARN {
		return nil, fmt.Errorf("%w: %s was not created as a cross-account replica of %s",
			ErrCrossAccountReplica, input.CrossAccountReplicaARN, primary.ARN)
	}

	if rErr := b.checkReplicaRestriction(input.ReplicaRestriction, primaryAccount, replicaARN.AccountID); rErr != nil {
		return nil, rErr
	}

	for _, e := range primary.CrossAccountReplicas {
		if e.ReplicaSecretARN != input.CrossAccountReplicaARN {
			return nil, fmt.Errorf("%w: a primary secret can have at most one cross-account replica",
				ErrCrossAccountReplica)
		}
	}

	primary.CrossAccountReplicas = []CrossAccountReplicaEntry{{
		ReplicaSecretARN:   input.CrossAccountReplicaARN,
		ReplicationRoleARN: input.ReplicationRoleARN,
	}}
	replica.CrossAccountPrimary = &CrossAccountPrimaryType{PrimarySecretARN: primary.ARN}

	b.syncCrossAccountReplicaLocked(primary)

	return &AssociateCrossAccountReplicaOutput{
		ARN:                    primary.ARN,
		CrossAccountReplicaARN: input.CrossAccountReplicaARN,
		ReplicationStatus:      primary.CrossAccountReplicas[0].ReplicationStatus,
	}, nil
}

func (b *InMemoryBackend) crossAccountPrimaryLocked(scope, secretID string) (*Secret, error) {
	primary, ok := b.secretGet(scope, b.resolveName(scope, secretID))
	if !ok {
		return nil, ErrSecretNotFound
	}

	if primary.DeletedDate != nil {
		return nil, fmt.Errorf("%w: secret %s is deleted", ErrSecretDeleted, secretID)
	}

	if primary.isReplica() || primary.CrossAccountPrimary != nil {
		return nil, fmt.Errorf("%w: %s is a replica secret; call this operation on the primary secret",
			ErrCrossAccountReplica, secretID)
	}

	return primary, nil
}

// DisassociateCrossAccountReplica unlinks a cross-account replica; the replica secret is kept and marked Detached.
func (b *InMemoryBackend) DisassociateCrossAccountReplica(
	ctx context.Context, input *DisassociateCrossAccountReplicaInput,
) (*DisassociateCrossAccountReplicaOutput, error) {
	replicaARN, err := parseSecretARN(input.CrossAccountReplicaARN)
	if err != nil {
		return nil, err
	}

	scope := b.scopeFor(ctx)

	b.mu.Lock("DisassociateCrossAccountReplica")
	defer b.mu.Unlock()

	primary, err := b.crossAccountPrimaryLocked(scope, input.SecretID)
	if err != nil {
		return nil, err
	}

	idx := -1

	for i, e := range primary.CrossAccountReplicas {
		if e.ReplicaSecretARN == input.CrossAccountReplicaARN {
			idx = i
		}
	}

	if idx < 0 {
		return nil, ErrSecretNotFound
	}

	primary.CrossAccountReplicas = append(primary.CrossAccountReplicas[:idx], primary.CrossAccountReplicas[idx+1:]...)
	if len(primary.CrossAccountReplicas) == 0 {
		primary.CrossAccountReplicas = nil
	}

	if replica := b.findSecretByARNLocked(
		b.accountScope(replicaARN.AccountID, replicaARN.Region), input.CrossAccountReplicaARN,
	); replica != nil && replica.CrossAccountPrimary != nil {
		replica.CrossAccountPrimary.ReplicationStatus = crossAccountStatusDetached
		replica.CrossAccountPrimary.StatusMessage = "the primary secret removed this replica"
	}

	return &DisassociateCrossAccountReplicaOutput{
		ARN:                    primary.ARN,
		CrossAccountReplicaARN: input.CrossAccountReplicaARN,
	}, nil
}

// syncCrossAccountReplicaLocked mirrors the primary's versions into each associated replica. Callers hold b.mu.
func (b *InMemoryBackend) syncCrossAccountReplicaLocked(primary *Secret) {
	for i := range primary.CrossAccountReplicas {
		entry := &primary.CrossAccountReplicas[i]

		replicaARN, err := parseSecretARN(entry.ReplicaSecretARN)
		if err != nil {
			continue
		}

		scope := b.accountScope(replicaARN.AccountID, replicaARN.Region)

		replica := b.findSecretByARNLocked(scope, entry.ReplicaSecretARN)
		if replica == nil || replica.CrossAccountPrimary == nil ||
			replica.CrossAccountPrimary.PrimarySecretARN != primary.ARN {
			entry.ReplicationStatus = crossAccountStatusFailed
			entry.StatusMessage = "the replica secret is gone or no longer a replica of this primary"

			continue
		}

		if entry.ReplicationStatus == crossAccountStatusDetached {
			continue
		}

		current := b.findVersion(primary, "", StagingLabelCurrent)
		if current == nil {
			entry.ReplicationStatus = crossAccountStatusFailed
			entry.StatusMessage = "no current secret version to replicate"
			replica.CrossAccountPrimary.ReplicationStatus = crossAccountStatusFailed
			replica.CrossAccountPrimary.StatusMessage = entry.StatusMessage

			continue
		}

		replica.Versions = cloneSecretVersionsForReplica(primary.Versions)
		replica.CurrentVersionID = primary.CurrentVersionID
		replica.Type = primary.Type
		replica.Description = primary.Description

		msg := "replicated version " + current.VersionID
		entry.ReplicationStatus, entry.StatusMessage = crossAccountStatusInSync, msg
		replica.CrossAccountPrimary.ReplicationStatus = crossAccountStatusInSync
		replica.CrossAccountPrimary.StatusMessage = msg
	}
}

// detachCrossAccountReplicaLocked marks the primary's entry for replica Detached when the replica stops replication.
func (b *InMemoryBackend) detachCrossAccountReplicaLocked(replica *Secret) {
	p := replica.CrossAccountPrimary
	replica.CrossAccountPrimary = nil

	primaryARN, err := parseSecretARN(p.PrimarySecretARN)
	if err != nil {
		return
	}

	primary := b.findSecretByARNLocked(b.accountScope(primaryARN.AccountID, primaryARN.Region), p.PrimarySecretARN)
	if primary == nil {
		return
	}

	for i := range primary.CrossAccountReplicas {
		if primary.CrossAccountReplicas[i].ReplicaSecretARN == replica.ARN {
			primary.CrossAccountReplicas[i].ReplicationStatus = crossAccountStatusDetached
			primary.CrossAccountReplicas[i].StatusMessage = "the replica secret stopped replication"
		}
	}
}

func pendingCrossAccountPrimary(primaryARN string) *CrossAccountPrimaryType {
	if primaryARN == "" {
		return nil
	}

	return &CrossAccountPrimaryType{
		PrimarySecretARN:  primaryARN,
		ReplicationStatus: crossAccountStatusPending,
		StatusMessage:     "waiting for the primary secret to associate this replica",
	}
}
