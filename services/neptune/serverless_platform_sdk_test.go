package neptune_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	neptunesdk "github.com/aws/aws-sdk-go-v2/service/neptune"
	"github.com/aws/aws-sdk-go-v2/service/neptune/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSDK_DescribeServerlessV2PlatformVersions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		in      neptunesdk.DescribeServerlessV2PlatformVersionsInput
		wantErr string
		want    int
	}{
		{name: "all", want: 1},
		{
			name: "engine",
			in:   neptunesdk.DescribeServerlessV2PlatformVersionsInput{Engine: aws.String("neptune")},
			want: 1,
		},
		{name: "other engine", in: neptunesdk.DescribeServerlessV2PlatformVersionsInput{Engine: aws.String("docdb")}},
		{
			name: "default only",
			in:   neptunesdk.DescribeServerlessV2PlatformVersionsInput{DefaultOnly: aws.Bool(true)},
			want: 1,
		},
		{name: "unknown version", in: neptunesdk.DescribeServerlessV2PlatformVersionsInput{
			ServerlessV2PlatformVersion: aws.String("99")}},
		{name: "max records high", in: neptunesdk.DescribeServerlessV2PlatformVersionsInput{MaxRecords: aws.Int32(101)},
			wantErr: "InvalidParameterValue"},
		{name: "bad marker", in: neptunesdk.DescribeServerlessV2PlatformVersionsInput{Marker: aws.String("!!")},
			wantErr: "InvalidParameterValue"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			out, err := newMembersClient(t).DescribeServerlessV2PlatformVersions(t.Context(), &tt.in)
			if tt.wantErr != "" {
				var ae smithy.APIError
				require.ErrorAs(t, err, &ae)
				assert.Equal(t, tt.wantErr, ae.ErrorCode())

				return
			}

			require.NoError(t, err)
			require.Len(t, out.ServerlessV2PlatformVersions, tt.want)

			if tt.want == 0 {
				return
			}

			v := out.ServerlessV2PlatformVersions[0]
			assert.Equal(t, "neptune", aws.ToString(v.Engine))
			assert.Equal(t, "1", aws.ToString(v.ServerlessV2PlatformVersion))
			assert.Equal(t, "enabled", aws.ToString(v.Status))
			assert.True(t, aws.ToBool(v.IsDefault))
			require.NotNil(t, v.ServerlessV2FeaturesSupport)
			assert.InDelta(t, 1, aws.ToFloat64(v.ServerlessV2FeaturesSupport.MinCapacity), 0)
			assert.InDelta(t, 128, aws.ToFloat64(v.ServerlessV2FeaturesSupport.MaxCapacity), 0)
		})
	}
}

func TestSDK_ServerlessClusterReportsPlatformVersion(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		scaling *types.ServerlessV2ScalingConfiguration
		want    string
	}{
		{name: "serverless", scaling: &types.ServerlessV2ScalingConfiguration{
			MinCapacity: aws.Float64(1), MaxCapacity: aws.Float64(4)}, want: "1"},
		{name: "provisioned"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c := mustCreateCluster(t, newMembersClient(t), "sv", func(in *neptunesdk.CreateDBClusterInput) {
				in.ServerlessV2ScalingConfiguration = tt.scaling
			})
			assert.Equal(t, tt.want, aws.ToString(c.ServerlessV2PlatformVersion))
		})
	}
}
