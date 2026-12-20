package integration_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk "github.com/aws/aws-sdk-go-v2/service/s3vectors"
	"github.com/aws/aws-sdk-go-v2/service/s3vectors/document"
	"github.com/aws/aws-sdk-go-v2/service/s3vectors/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIntegration_S3Vectors_BucketIndexAndQuery(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	ctx := t.Context()
	client := sdk.NewFromConfig(newSDKConfig(t), func(o *sdk.Options) { o.BaseEndpoint = aws.String(endpoint) })
	bucket := aws.String("it-vectors-bucket")

	created, err := client.CreateVectorBucket(ctx, &sdk.CreateVectorBucketInput{
		VectorBucketName: bucket, Tags: map[string]string{"team": "it"},
	})
	require.NoError(t, err)

	_, err = client.CreateVectorBucket(ctx, &sdk.CreateVectorBucketInput{VectorBucketName: bucket})
	assert.Equal(t, "ConflictException", awsErrorCode(err))

	got, err := client.GetVectorBucket(ctx, &sdk.GetVectorBucketInput{VectorBucketName: bucket})
	require.NoError(t, err)
	assert.Equal(t, aws.ToString(created.VectorBucketArn), aws.ToString(got.VectorBucket.VectorBucketArn))

	tags, err := client.ListTagsForResource(ctx, &sdk.ListTagsForResourceInput{ResourceArn: created.VectorBucketArn})
	require.NoError(t, err)
	assert.Equal(t, "it", tags.Tags["team"])

	policy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*",` +
		`"Action":"s3vectors:*","Resource":"*"}]}`
	_, err = client.PutVectorBucketPolicy(
		ctx,
		&sdk.PutVectorBucketPolicyInput{VectorBucketName: bucket, Policy: aws.String(policy)},
	)
	require.NoError(t, err)

	pol, err := client.GetVectorBucketPolicy(ctx, &sdk.GetVectorBucketPolicyInput{VectorBucketName: bucket})
	require.NoError(t, err)
	assert.JSONEq(t, policy, aws.ToString(pol.Policy))

	_, err = client.CreateIndex(ctx, &sdk.CreateIndexInput{
		VectorBucketName: bucket, IndexName: aws.String("it-index"), DataType: types.DataTypeFloat32,
		Dimension: aws.Int32(2), DistanceMetric: types.DistanceMetricEuclidean,
	})
	require.NoError(t, err)

	_, err = client.CreateIndex(ctx, &sdk.CreateIndexInput{
		VectorBucketName: bucket, IndexName: aws.String("BAD"), DataType: types.DataTypeFloat32,
		Dimension: aws.Int32(2), DistanceMetric: types.DistanceMetricEuclidean,
	})
	assert.Equal(t, "ValidationException", awsErrorCode(err))

	put := func(key string, meta map[string]any, data ...float32) types.PutInputVector {
		return types.PutInputVector{
			Key: aws.String(key), Data: &types.VectorDataMemberFloat32{Value: data},
			Metadata: document.NewLazyDocument(meta),
		}
	}

	_, err = client.PutVectors(ctx, &sdk.PutVectorsInput{
		VectorBucketName: bucket, IndexName: aws.String("it-index"),
		Vectors: []types.PutInputVector{
			put("a", map[string]any{"kind": "x"}, 0, 0),
			put("b", map[string]any{"kind": "y"}, 1, 1),
			put("c", map[string]any{"kind": "x"}, 5, 5),
		},
	})
	require.NoError(t, err)

	_, err = client.PutVectors(ctx, &sdk.PutVectorsInput{
		VectorBucketName: bucket, IndexName: aws.String("it-index"),
		Vectors: []types.PutInputVector{put("bad", nil, 1, 2, 3)},
	})
	assert.Equal(t, "ValidationException", awsErrorCode(err))

	q, err := client.QueryVectors(ctx, &sdk.QueryVectorsInput{
		VectorBucketName: bucket, IndexName: aws.String("it-index"), TopK: aws.Int32(2),
		QueryVector: &types.VectorDataMemberFloat32{Value: []float32{0.9, 0.9}}, ReturnDistance: true,
	})
	require.NoError(t, err)
	require.Len(t, q.Vectors, 2)
	assert.Equal(t, "b", aws.ToString(q.Vectors[0].Key))
	assert.Equal(t, "a", aws.ToString(q.Vectors[1].Key))

	filtered, err := client.QueryVectors(ctx, &sdk.QueryVectorsInput{
		VectorBucketName: bucket, IndexName: aws.String("it-index"), TopK: aws.Int32(5),
		QueryVector: &types.VectorDataMemberFloat32{Value: []float32{0.9, 0.9}},
		Filter:      document.NewLazyDocument(map[string]any{"kind": "x"}),
	})
	require.NoError(t, err)
	assert.Len(t, filtered.Vectors, 2)

	gotVecs, err := client.GetVectors(ctx, &sdk.GetVectorsInput{
		VectorBucketName: bucket, IndexName: aws.String("it-index"), Keys: []string{"a", "c"}, ReturnData: true,
	})
	require.NoError(t, err)
	assert.Len(t, gotVecs.Vectors, 2)

	listed, err := client.ListVectors(
		ctx,
		&sdk.ListVectorsInput{VectorBucketName: bucket, IndexName: aws.String("it-index")},
	)
	require.NoError(t, err)
	assert.Len(t, listed.Vectors, 3)

	_, err = client.DeleteVectors(ctx, &sdk.DeleteVectorsInput{
		VectorBucketName: bucket, IndexName: aws.String("it-index"), Keys: []string{"c"},
	})
	require.NoError(t, err)

	idx, err := client.ListIndexes(ctx, &sdk.ListIndexesInput{VectorBucketName: bucket})
	require.NoError(t, err)
	assert.Len(t, idx.Indexes, 1)

	_, err = client.DeleteVectorBucket(ctx, &sdk.DeleteVectorBucketInput{VectorBucketName: bucket})
	assert.Equal(t, "ConflictException", awsErrorCode(err), "bucket still has an index")

	_, err = client.DeleteIndex(ctx, &sdk.DeleteIndexInput{VectorBucketName: bucket, IndexName: aws.String("it-index")})
	require.NoError(t, err)

	_, err = client.DeleteVectorBucket(ctx, &sdk.DeleteVectorBucketInput{VectorBucketName: bucket})
	require.NoError(t, err)

	_, err = client.GetVectorBucket(ctx, &sdk.GetVectorBucketInput{VectorBucketName: bucket})
	assert.Equal(t, "NotFoundException", awsErrorCode(err))
}
