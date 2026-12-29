package inspector2_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/inspector2"
)

func TestAMIFindings(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		seedImage   string
		advance     time.Duration
		wantCount   int
		scan        bool
		wantScanned bool
		wantErr     bool
	}{
		{
			name:        "scanned ami",
			scan:        true,
			advance:     10 * time.Minute,
			seedImage:   testAMI,
			wantScanned: true,
			wantCount:   1,
		},
		{name: "scan still running", scan: true, advance: time.Minute, seedImage: testAMI},
		{name: "never scanned", seedImage: testAMI},
		{name: "windows scan failed", seedImage: testWindowsAMI, scan: true, advance: 10 * time.Minute},
		{name: "bad image id", seedImage: "vol-123", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			f := newOnDemandFixture(t, 5*time.Minute)

			_, err := f.backend.SeedAMIFinding(tt.seedImage, "snap-1", inspector2.Finding{Title: "CVE-2026-0001"})
			if tt.wantErr {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)

			if tt.scan {
				f.start(t, tt.seedImage)
				*f.now = f.now.Add(tt.advance)
			}

			got, scanned := f.backend.ImageFindings(tt.seedImage)
			assert.Equal(t, tt.wantScanned, scanned)
			assert.Len(t, got, tt.wantCount)
		})
	}
}

func TestAMIFindingsAreIsolatedFromCallers(t *testing.T) {
	t.Parallel()

	tests := []struct {
		mutate func(f *inspector2.Finding)
		name   string
	}{
		{name: "input after seed", mutate: func(f *inspector2.Finding) {
			f.PackageVulnerabilityDetails.VulnerablePackages[0].FilePath = "/mutated"
			f.Resources[0].Tags["k"] = "mutated"
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			f := newOnDemandFixture(t, 5*time.Minute)
			in := inspector2.Finding{
				Title: "CVE-2026-0001",
				PackageVulnerabilityDetails: &inspector2.PackageVulnerabilityDetails{
					VulnerablePackages: []inspector2.VulnerablePackage{{Name: "openssl", FilePath: "/usr/lib"}},
				},
				Resources: []inspector2.FindingResource{{Type: "AWS_EC2_INSTANCE", Tags: map[string]string{"k": "v"}}},
			}

			ret, err := f.backend.SeedAMIFinding(testAMI, "snap-1", in)
			require.NoError(t, err)

			f.start(t, testAMI)
			*f.now = f.now.Add(10 * time.Minute)

			tt.mutate(&in)
			tt.mutate(ret)

			got, scanned := f.backend.ImageFindings(testAMI)
			require.True(t, scanned)
			require.Len(t, got, 1)
			assert.Equal(t, "/usr/lib", got[0].Finding.PackageVulnerabilityDetails.VulnerablePackages[0].FilePath)
			assert.Equal(t, "v", got[0].Finding.Resources[0].Tags["k"])

			tt.mutate(&got[0].Finding)

			again, _ := f.backend.ImageFindings(testAMI)
			assert.Equal(t, "/usr/lib", again[0].Finding.PackageVulnerabilityDetails.VulnerablePackages[0].FilePath)
		})
	}
}
