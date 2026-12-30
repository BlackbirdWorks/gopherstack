package inspector2

import (
	"fmt"
	"maps"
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

	b.amiFindings.Put(&AMIFinding{ImageID: imageID, SnapshotID: snapshotID, Finding: cloneFinding(stored)})

	out := cloneFinding(stored)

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
			c := *f
			c.Finding = cloneFinding(f.Finding)
			out = append(out, c)
		}
	}

	slices.SortFunc(
		out,
		func(a, c AMIFinding) int { return strings.Compare(a.Finding.FindingArn, c.Finding.FindingArn) },
	)

	return out, true
}

func cloneFinding(f Finding) Finding {
	f.ExploitObserved = clonePtr(f.ExploitObserved)
	f.CisaData = clonePtr(f.CisaData)

	if f.PackageVulnerabilityDetails != nil {
		d := *f.PackageVulnerabilityDetails
		d.VulnerablePackages = slices.Clone(d.VulnerablePackages)
		f.PackageVulnerabilityDetails = &d
	}

	f.Resources = slices.Clone(f.Resources)
	for i, r := range f.Resources {
		f.Resources[i].Tags = maps.Clone(r.Tags)
		f.Resources[i].ImageTags = slices.Clone(r.ImageTags)
	}

	f.Ttps = slices.Clone(f.Ttps)
	f.ReferenceUrls = slices.Clone(f.ReferenceUrls)
	f.Tools = slices.Clone(f.Tools)
	f.Evidences = slices.Clone(f.Evidences)
	f.Cwes = slices.Clone(f.Cwes)

	return f
}
