package secretsmanager

import "context"

func (h *Handler) smReplicationActions() map[string]smActionFn {
	return map[string]smActionFn{
		"ReplicateSecretToRegions": decodeAction(
			func(ctx context.Context, input *ReplicateSecretToRegionsInput) (any, error) {
				return h.Backend.ReplicateSecretToRegions(ctx, input)
			}),
		"RemoveRegionsFromReplication": decodeAction(
			func(ctx context.Context, input *RemoveRegionsFromReplicationInput) (any, error) {
				return h.Backend.RemoveRegionsFromReplication(ctx, input)
			}),
		"AssociateCrossAccountReplica": decodeAction(
			func(ctx context.Context, input *AssociateCrossAccountReplicaInput) (any, error) {
				return h.Backend.AssociateCrossAccountReplica(ctx, input)
			}),
		"DisassociateCrossAccountReplica": decodeAction(
			func(ctx context.Context, input *DisassociateCrossAccountReplicaInput) (any, error) {
				return h.Backend.DisassociateCrossAccountReplica(ctx, input)
			}),
		"StopReplicationToReplica": decodeAction(
			func(ctx context.Context, input *StopReplicationToReplicaInput) (any, error) {
				return h.Backend.StopReplicationToReplica(ctx, input)
			}),
	}
}
