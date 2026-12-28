package storage

import (
	"testing"
	"time"

	cebackend "github.com/blackbirdworks/gopherstack/services/ce"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	budgetsbackend "github.com/blackbirdworks/gopherstack/services/budgets"
)

func TestBudgetsSpendFilterCarriesCategoryAndProductAttributes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		expr *budgetsbackend.Expression
		name string
	}{
		{
			name: "cost_categories",
			expr: &budgetsbackend.Expression{CostCategories: &budgetsbackend.ValuesFilter{
				Key: "Team", Values: []string{"blue"}, MatchOptions: []string{"EQUALS"},
			}},
		},
		{
			name: "product_attributes",
			expr: &budgetsbackend.Expression{ProductAttributes: &budgetsbackend.ValuesFilter{
				Key: "model", Values: []string{"Claude"},
			}},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got := budgetsSpendFilter(&budgetsbackend.Expression{And: []budgetsbackend.Expression{*tc.expr}})
			require.Len(t, got.And, 1)

			switch {
			case tc.expr.CostCategories != nil:
				require.NotNil(t, got.And[0].CostCategories)
				assert.Equal(t, "Team", got.And[0].CostCategories.Key)
				assert.Equal(t, []string{"blue"}, got.And[0].CostCategories.Values)
			default:
				require.NotNil(t, got.And[0].ProductAttributes)
				assert.Equal(t, "model", got.And[0].ProductAttributes.Key)
			}
		})
	}
}
func TestBudgetsCESpendLedgerDimensionsAndChargeTypes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		filters map[string][]string
		name    string
		want    float64
	}{
		{name: "tax in az", filters: map[string][]string{"AZ": {"zz-1a"}}, want: 7},
		{name: "tax excluded", filters: map[string][]string{"AZ": {"zz-1a"}, "ExcludeChargeType": {"Tax"}}, want: 0},
		{name: "other az", filters: map[string][]string{"AZ": {"zz-1b"}}, want: 0},
		{name: "operation", filters: map[string][]string{"Operation": {"RunInstances"}, "AZ": {"zz-1a"}}, want: 7},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			b := cebackend.NewInMemoryBackend("123456789012", "us-east-1")
			b.Reset()
			b.RecordCharge(cebackend.CostEntry{
				Date: "2030-01-02", Service: "svc", ChargeType: "Tax", AvailabilityZone: "zz-1a",
				Operation: "RunInstances", UnblendedCost: 7,
			})

			from, to := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2030, 1, 3, 0, 0, 0, 0, time.UTC)
			got, ok := budgetsCESpend{ce: b}.Spend(from, to, tc.filters, "UnblendedCost")
			assert.True(t, ok)
			assert.InDelta(t, tc.want, got, 1e-9)
		})
	}
}
