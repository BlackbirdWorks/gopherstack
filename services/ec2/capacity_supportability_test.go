package ec2_test

import (
	"bytes"
	"errors"
	"log/slog"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ec2sdk "github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/logger"
	"github.com/blackbirdworks/gopherstack/services/ec2"
)

func TestGetCapacityManagerSupportabilityScores(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		wantCode  string
		wantAgg   ec2types.SupportabilityScore
		wantScore []ec2types.SupportabilityScore
		input     ec2sdk.GetCapacityManagerSupportabilityScoresInput
	}{
		{
			name: "high for small request",
			input: ec2sdk.GetCapacityManagerSupportabilityScoresInput{
				CapacityAmount: aws.Int32(5), CapacityUnit: ec2types.CapacityUnitInstances,
				MarketType: ec2types.SupportabilityMarketTypeOnDemand, InstanceTypes: []string{"m5.large"},
				CapacityAvailabilityZoneIds: []string{"use1-az1"},
			},
			wantAgg:   ec2types.SupportabilityScoreHigh,
			wantScore: []ec2types.SupportabilityScore{ec2types.SupportabilityScoreHigh},
		},
		{
			name: "low for huge request",
			input: ec2sdk.GetCapacityManagerSupportabilityScoresInput{
				CapacityAmount: aws.Int32(100000), CapacityUnit: ec2types.CapacityUnitInstances,
				MarketType: ec2types.SupportabilityMarketTypeSpot, InstanceTypes: []string{"m5.large"},
				CapacityAvailabilityZoneIds: []string{"use1-az1"},
			},
			wantAgg:   ec2types.SupportabilityScoreLow,
			wantScore: []ec2types.SupportabilityScore{ec2types.SupportabilityScoreLow},
		},
		{
			name: "unknown type and zone",
			input: ec2sdk.GetCapacityManagerSupportabilityScoresInput{
				CapacityAmount: aws.Int32(1), CapacityUnit: ec2types.CapacityUnitVcpus,
				MarketType: ec2types.SupportabilityMarketTypeOnDemand, InstanceTypes: []string{"m5.large", "zz9.mega"},
				CapacityAvailabilityZoneIds: []string{"use1-az1", "euw1-az1"},
			},
			wantAgg: ec2types.SupportabilityScoreHigh,
			wantScore: []ec2types.SupportabilityScore{
				ec2types.SupportabilityScoreHigh, ec2types.SupportabilityScoreUnsupported,
				ec2types.SupportabilityScoreUnsupported, ec2types.SupportabilityScoreUnsupported,
			},
		},
		{
			name: "no types given",
			input: ec2sdk.GetCapacityManagerSupportabilityScoresInput{
				CapacityAmount:              aws.Int32(1),
				CapacityUnit:                ec2types.CapacityUnitInstances,
				MarketType:                  ec2types.SupportabilityMarketTypeOnDemand,
				CapacityAvailabilityZoneIds: []string{"use1-az1"},
			},
			wantCode: "InvalidParameterValue",
		},
		{
			name: "zero amount",
			input: ec2sdk.GetCapacityManagerSupportabilityScoresInput{
				CapacityAmount: aws.Int32(0), CapacityUnit: ec2types.CapacityUnitInstances,
				MarketType: ec2types.SupportabilityMarketTypeOnDemand, InstanceTypes: []string{"m5.large"},
				CapacityAvailabilityZoneIds: []string{"use1-az1"},
			},
			wantCode: "InvalidParameterValue",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var buf bytes.Buffer

			h := ec2.NewHandler(ec2.NewInMemoryBackend("000000000000", "us-east-1"))
			require.NoError(t, h.StartWorker(logger.Save(t.Context(), slog.New(slog.NewTextHandler(&buf, nil)))))

			out, err := newTestEC2Client(t, h).GetCapacityManagerSupportabilityScores(t.Context(), &tt.input)
			if tt.wantCode != "" {
				apiErr, ok := errors.AsType[smithy.APIError](err)
				require.True(t, ok)
				assert.Equal(t, tt.wantCode, apiErr.ErrorCode())

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantAgg, out.AggregateScore)

			var got []ec2types.SupportabilityScore
			for _, s := range out.CapacityManagerSupportabilityScores {
				got = append(got, s.Score)
			}

			assert.ElementsMatch(t, tt.wantScore, got)
			assert.Contains(t, buf.String(), "not live capacity")
		})
	}
}
