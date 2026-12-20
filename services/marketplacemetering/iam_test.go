package marketplacemetering_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"

	mm "github.com/blackbirdworks/gopherstack/services/marketplacemetering"
)

func TestIAMAction(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		path   string
		target string
		want   string
	}{
		{name: "meter usage", path: "/", target: "AWSMPMeteringService.MeterUsage", want: "aws-marketplace:MeterUsage"},
		{
			name:   "resolve customer",
			path:   "/",
			target: "AWSMPMeteringService.ResolveCustomer",
			want:   "aws-marketplace:ResolveCustomer",
		},
		{name: "seed surface", path: "/_gopherstack/marketplace/products"},
		{name: "foreign target", path: "/", target: "AWSMPEntitlementService.GetEntitlements"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			h := mm.NewHandler(mm.NewInMemoryBackend(testAccount, "us-east-1"))
			req := httptest.NewRequest(http.MethodPost, tt.path, http.NoBody)

			if tt.target != "" {
				req.Header.Set("X-Amz-Target", tt.target)
			}

			assert.Equal(t, tt.want, h.IAMAction(req))
		})
	}
}
