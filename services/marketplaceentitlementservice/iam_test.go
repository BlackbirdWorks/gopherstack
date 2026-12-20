package marketplaceentitlementservice_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"

	ent "github.com/blackbirdworks/gopherstack/services/marketplaceentitlementservice"
)

func TestIAMAction(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		path   string
		target string
		want   string
	}{
		{
			name:   "json target",
			path:   "/",
			target: "AWSMPEntitlementService.GetEntitlements",
			want:   "aws-marketplace:GetEntitlements",
		},
		{
			name: "cbor path", path: "/service/AWSMPEntitlementService/operation/GetEntitlements",
			want: "aws-marketplace:GetEntitlements",
		},
		{name: "foreign target", path: "/", target: "AWSMPMeteringService.MeterUsage"},
		{name: "foreign path", path: "/other"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			h := ent.NewHandler(ent.NewInMemoryBackend(testAccount, "us-east-1"))
			req := httptest.NewRequest(http.MethodPost, tt.path, http.NoBody)

			if tt.target != "" {
				req.Header.Set("X-Amz-Target", tt.target)
			}

			assert.Equal(t, tt.want, h.IAMAction(req))
		})
	}
}
