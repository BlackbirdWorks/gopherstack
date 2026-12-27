package storage

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	cebackend "github.com/blackbirdworks/gopherstack/services/ce"
)

func TestCECostSourceCarriesLedgerDimensions(t *testing.T) {
	t.Parallel()

	b := cebackend.NewInMemoryBackend("123456789012", "us-east-1")
	day := time.Now().UTC().AddDate(0, 0, -2).Truncate(24 * time.Hour)
	b.RecordCharge(cebackend.CostEntry{
		Date: day.Format("2006-01-02"), Service: "Amazon Elastic Compute Cloud - Compute", Region: "us-east-1",
		Account: "123456789012", ChargeType: "Tax", AvailabilityZone: "us-east-1b", Operation: "RunInstances",
		Tags: map[string]string{"team": "blue"}, UnblendedCost: 3,
	})

	lines := ceCostSource{ce: b}.CostLines(day, day.AddDate(0, 0, 1))

	var tax, usage int

	for _, l := range lines {
		switch l.ChargeType {
		case "Tax":
			tax++

			assert.Equal(t, "us-east-1b", l.AvailabilityZone)
			assert.Equal(t, "blue", l.Tags["team"])
			assert.InDelta(t, 3, l.Unblended, 1e-9)
		case "":
			usage++
		}
	}

	require.Equal(t, 1, tax)
	assert.Positive(t, usage)
}
