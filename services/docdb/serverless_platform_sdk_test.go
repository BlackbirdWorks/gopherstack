package docdb_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	docdbsdk "github.com/aws/aws-sdk-go-v2/service/docdb"
	"github.com/aws/aws-sdk-go-v2/service/docdb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRealClient_DescribeServerlessV2PlatformVersions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		in      docdbsdk.DescribeServerlessV2PlatformVersionsInput
		wantErr string
		want    int
	}{
		{name: "all", want: 1},
		{name: "engine", in: docdbsdk.DescribeServerlessV2PlatformVersionsInput{Engine: aws.String("docdb")}, want: 1},
		{name: "other engine", in: docdbsdk.DescribeServerlessV2PlatformVersionsInput{Engine: aws.String("neptune")}},
		{
			name: "default only",
			in:   docdbsdk.DescribeServerlessV2PlatformVersionsInput{DefaultOnly: aws.Bool(true)},
			want: 1,
		},
		{name: "unknown version", in: docdbsdk.DescribeServerlessV2PlatformVersionsInput{
			ServerlessV2PlatformVersion: aws.String("99")}},
		{name: "max records low", in: docdbsdk.DescribeServerlessV2PlatformVersionsInput{MaxRecords: aws.Int32(5)},
			wantErr: "InvalidParameterValue"},
		{name: "bad marker", in: docdbsdk.DescribeServerlessV2PlatformVersionsInput{Marker: aws.String("!!")},
			wantErr: "InvalidParameterValue"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			out, err := newRealClient(t).DescribeServerlessV2PlatformVersions(t.Context(), &tt.in)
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
			assert.Equal(t, "docdb", aws.ToString(v.Engine))
			assert.Equal(t, "1", aws.ToString(v.ServerlessV2PlatformVersion))
			assert.Equal(t, "enabled", aws.ToString(v.Status))
			assert.True(t, aws.ToBool(v.IsDefault))
			require.NotNil(t, v.ServerlessV2FeaturesSupport)
			assert.InDelta(t, 0.5, aws.ToFloat64(v.ServerlessV2FeaturesSupport.MinCapacity), 0)
			assert.InDelta(t, 256, aws.ToFloat64(v.ServerlessV2FeaturesSupport.MaxCapacity), 0)
		})
	}
}

func TestRealClient_ServerlessClusterReportsPlatformVersion(t *testing.T) {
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

			out, err := newRealClient(t).CreateDBCluster(t.Context(), &docdbsdk.CreateDBClusterInput{
				DBClusterIdentifier: aws.String("sv"), Engine: aws.String("docdb"), EngineVersion: aws.String("5.0.0"),
				ServerlessV2ScalingConfiguration: tt.scaling,
			})
			require.NoError(t, err)
			assert.Equal(t, tt.want, aws.ToString(out.DBCluster.ServerlessV2PlatformVersion))
		})
	}
}
