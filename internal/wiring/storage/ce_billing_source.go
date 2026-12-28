package storage

import (
	"time"

	"github.com/blackbirdworks/gopherstack/pkgs/billingexport"
	cebackend "github.com/blackbirdworks/gopherstack/services/ce"
)

const ceDayLayout = "2006-01-02"

// ceCostSource derives daily cost lines from the Cost Explorer ledger.
type ceCostSource struct{ ce *cebackend.InMemoryBackend }

func (c ceCostSource) CostLines(start, end time.Time) []billingexport.CostLine {
	entries := c.ce.LedgerEntries(start.Format(ceDayLayout), end.Format(ceDayLayout))
	lines := make([]billingexport.CostLine, 0, len(entries))

	for i := range entries {
		e := &entries[i]

		day, err := time.Parse(ceDayLayout, e.Date)
		if err != nil {
			continue
		}

		lines = append(lines, billingexport.CostLine{
			Day: day, Service: e.Service, Region: e.Region, UsageType: e.UsageType, Account: e.Account,
			AvailabilityZone: e.AvailabilityZone, InstanceType: e.InstanceType, Operation: e.Operation,
			ChargeType: e.ChargeType, PurchaseType: e.PurchaseType, ProductFamily: e.ProductFamily,
			UsageTypeGroup: e.UsageTypeGroup, ResourceID: e.ResourceID, Tags: e.Tags,
			Blended: e.BlendedCost, Unblended: e.UnblendedCost, Usage: e.UsageQuantity,
		})
	}

	return lines
}

// ceCostCategorizer exposes Cost Explorer's cost categories to CUR reports.
type ceCostCategorizer struct{ ce *cebackend.InMemoryBackend }

func (c ceCostCategorizer) CostCategoryNames() []string { return c.ce.GetCostCategoryNames() }

func (c ceCostCategorizer) CostCategoryValue(name string, l *billingexport.CostLine) string {
	e := cebackend.CostEntry{
		Date: l.Day.Format(ceDayLayout), Service: l.Service, Region: l.Region, UsageType: l.UsageType,
		Account: l.Account, AvailabilityZone: l.AvailabilityZone, InstanceType: l.InstanceType,
		Operation: l.Operation, ChargeType: l.ChargeType, PurchaseType: l.PurchaseType,
		ProductFamily: l.ProductFamily, UsageTypeGroup: l.UsageTypeGroup, ResourceID: l.ResourceID, Tags: l.Tags,
	}

	return c.ce.CostCategoryValue(name, &e)
}

// NewCECostSource exposes the Cost Explorer ledger as CUR and Data Exports cost lines.
func NewCECostSource(ce *cebackend.InMemoryBackend) ceCostSource {
	return ceCostSource{ce: ce}
}

// NewCECostCategorizer exposes Cost Explorer cost categories to CUR reports.
func NewCECostCategorizer(ce *cebackend.InMemoryBackend) ceCostCategorizer {
	return ceCostCategorizer{ce: ce}
}
