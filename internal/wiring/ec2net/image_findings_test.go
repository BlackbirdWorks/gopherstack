package ec2net

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/config"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	ec2backend "github.com/blackbirdworks/gopherstack/services/ec2"
	inspector2backend "github.com/blackbirdworks/gopherstack/services/inspector2"
)

func TestInspector2ImageFindingsAdapter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		wantBody string
		wantNot  string
		scan     bool
	}{
		{name: "scanned image", scan: true, wantBody: "CVE-2026-1111"},
		{name: "unscanned image", wantNot: "CVE-2026-1111"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc, err := (&ec2backend.Provider{}).Init(&service.AppContext{
				Config:     testConfig{cfg: config.NewGlobalConfig("000000000000", "us-east-1", 0, 0, false, 0)},
				JanitorCtx: t.Context(),
			})
			require.NoError(t, err)

			ec2H, ok := svc.(*ec2backend.Handler)
			require.True(t, ok)

			inspBackend := inspector2backend.NewInMemoryBackend("000000000000", "us-east-1")
			inspH := inspector2backend.NewHandler(inspBackend)

			wireInspector2AMIResolver(inspH, ec2H)

			imageID := ec2H.Backend.DescribeImages()[0].ImageID

			_, err = inspBackend.SeedAMIFinding(imageID, "snap-0123456789abcdef0", inspector2backend.Finding{
				Title: "CVE-2026-1111", Severity: inspector2backend.FindingSeverity{Label: "HIGH", Score: 7.5},
			})
			require.NoError(t, err)

			if tt.scan {
				_, err = inspBackend.StartOnDemandScan("AMI", imageID)
				require.NoError(t, err)
			}

			req := httptest.NewRequest(http.MethodPost, "/",
				strings.NewReader("Action=GetImageFindings&Version=2016-11-15&ImageId="+imageID))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

			rec := httptest.NewRecorder()
			require.NoError(t, ec2H.Handler()(echo.New().NewContext(req, rec)))
			require.Equal(t, http.StatusOK, rec.Code)

			if tt.wantBody != "" {
				assert.Contains(t, rec.Body.String(), tt.wantBody)
				assert.Contains(t, rec.Body.String(), "<severityLabel>high</severityLabel>")
			}

			if tt.wantNot != "" {
				assert.NotContains(t, rec.Body.String(), tt.wantNot)
			}
		})
	}
}
