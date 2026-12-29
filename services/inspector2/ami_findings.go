package inspector2

import (
	"fmt"
	"slices"
	"strings"
)

// AMIFinding is a vulnerability finding recorded against an AMI; EC2 GetImageFindings reads it.
type AMIFinding struct {
	ImageID    string  `json:"imageId"`
	SnapshotID string  `json:"snapshotId,omitempty"`
	Finding    Finding `json:"finding"`
}

func amiFindingKeyFn(v *AMIFinding) string { return v.ImageID + "|" + v.Finding.FindingArn }

// SeedAMIFinding records a finding against an AMI, with the same defaults and validation as SeedFinding.
// It is visible through ImageFindings once an on-demand scan of the AMI has succeeded.
func (b *InMemoryBackend) SeedAMIFinding(imageID, snapshotID string, f Finding) (*Finding, error) {
	if !amiIDPattern.MatchString(imageID) {
		return nil, fmt.Errorf("%w: imageId must be an AMI id such as ami-0123456789abcdef0", ErrValidation)
	}

	b.mu.Lock("SeedAMIFinding")
	defer b.mu.Unlock()

	stored, err := b.normalizeFindingLocked(f)
	if err != nil {
		return nil, err
	}

	b.amiFindings.Put(&AMIFinding{ImageID: imageID, SnapshotID: snapshotID, Finding: stored})

	out := stored

	return &out, nil
}

// ImageFindings returns the findings recorded for an AMI and whether Inspector has scanned it.
// Real Inspector reports findings only for AMIs it has scanned.
func (b *InMemoryBackend) ImageFindings(imageID string) ([]AMIFinding, bool) {
	b.mu.Lock("ImageFindings")
	defer b.mu.Unlock()

	scanned := false

	for _, s := range b.onDemandScans.All() {
		b.settleOnDemandScanLocked(s)

		if s.ResourceID == imageID && s.Status == onDemandSuccessful {
			scanned = true
		}
	}

	if !scanned {
		return nil, false
	}

	var out []AMIFinding

	for _, f := range b.amiFindings.All() {
		if f.ImageID == imageID {
			out = append(out, *f)
		}
	}

	slices.SortFunc(
		out,
		func(a, c AMIFinding) int { return strings.Compare(a.Finding.FindingArn, c.Finding.FindingArn) },
	)

	return out, true
}
