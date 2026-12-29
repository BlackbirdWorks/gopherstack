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
