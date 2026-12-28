package app

import (
	wiringstorage "github.com/blackbirdworks/gopherstack/internal/wiring/storage"

	"github.com/blackbirdworks/gopherstack/pkgs/billingexport"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	bcmbackend "github.com/blackbirdworks/gopherstack/services/bcmdataexports"
	cebackend "github.com/blackbirdworks/gopherstack/services/ce"
	curbackend "github.com/blackbirdworks/gopherstack/services/cur"
	s3backend "github.com/blackbirdworks/gopherstack/services/s3"
)

// wireBillingExports connects CUR and Data Exports to S3 (delivery sink) and Cost Explorer (row source).
func wireBillingExports(byName map[string]service.Registerable) {
	var store billingexport.ObjectStore

	if s3H, ok := byName["S3"].(*s3backend.S3Handler); ok {
		if bk, bkOk := s3H.Backend.(*s3backend.InMemoryBackend); bkOk {
			store = bk
		}
	}

	var costs billingexport.CostSource

	if ceH, ok := byName["Ce"].(*cebackend.Handler); ok {
		costs = wiringstorage.NewCECostSource(ceH.Backend)
	}

	if h, ok := byName["CUR"].(*curbackend.Handler); ok {
		if store != nil {
			h.Backend.SetObjectStore(store)
		}

		if costs != nil {
			h.Backend.SetCostSource(costs)
		}

		if ceH, ceOk := byName["Ce"].(*cebackend.Handler); ceOk {
			h.Backend.SetCostCategorizer(wiringstorage.NewCECostCategorizer(ceH.Backend))
		}
	}

	if h, ok := byName["BCMDataExports"].(*bcmbackend.Handler); ok {
		if store != nil {
			h.Backend.SetObjectStore(store)
		}

		if costs != nil {
			h.Backend.SetCostSource(costs)
		}
	}
}
