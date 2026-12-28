package app

import (
	"github.com/labstack/echo/v5"

	"github.com/blackbirdworks/gopherstack/pkgs/service"
	pricingbackend "github.com/blackbirdworks/gopherstack/services/pricing"
)

// registerPricingEndpoints serves the price list files that GetPriceListFileUrl points at.
func registerPricingEndpoints(e *echo.Echo, services []service.Registerable) {
	for _, svc := range services {
		if h, ok := svc.(*pricingbackend.Handler); ok {
			e.GET(pricingbackend.FilePathPattern, h.ServePriceListFile)
		}
	}
}
