package integration_test

import (
	"archive/zip"
	"bytes"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/codegurureviewer"
	"github.com/aws/aws-sdk-go-v2/service/codegurureviewer/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIntegration_CodeGuruReviewer_S3ReviewAndFeedback(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	ctx := t.Context()
	bucket := "codeguru-reviewer-it"

	var zbuf bytes.Buffer

	zw := zip.NewWriter(&zbuf)
	w, err := zw.Create("app/db.py")
	require.NoError(t, err)

	_, err = w.Write([]byte("q = f\"select * from t where a = {a}\"\n"))
	require.NoError(t, err)
	require.NoError(t, zw.Close())

	s3c := createS3Client(t)
	_, err = s3c.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)

	_, err = s3c.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(bucket), Key: aws.String("code/src.zip"), Body: bytes.NewReader(zbuf.Bytes()),
	})
	require.NoError(t, err)

	client := codegurureviewer.NewFromConfig(newSDKConfig(t), func(o *codegurureviewer.Options) {
		o.BaseEndpoint = aws.String(endpoint)
	})

	assoc, err := client.AssociateRepository(ctx, &codegurureviewer.AssociateRepositoryInput{
		Repository: &types.Repository{S3Bucket: &types.S3Repository{
			BucketName: aws.String(bucket), Name: aws.String("it-s3app"),
		}},
	})
	require.NoError(t, err)

	arn := assoc.RepositoryAssociation.AssociationArn

	require.Eventually(t, func() bool {
		d, descErr := client.DescribeRepositoryAssociation(ctx, &codegurureviewer.DescribeRepositoryAssociationInput{
			AssociationArn: arn,
		})

		return descErr == nil && d.RepositoryAssociation.State == types.RepositoryAssociationStateAssociated
	}, 2*time.Minute, time.Second)

	review, err := client.CreateCodeReview(ctx, &codegurureviewer.CreateCodeReviewInput{
		Name:                     aws.String("it-review"),
		RepositoryAssociationArn: arn,
		Type: &types.CodeReviewType{RepositoryAnalysis: &types.RepositoryAnalysis{
			SourceCodeType: &types.SourceCodeType{S3BucketRepository: &types.S3BucketRepository{
				Name: aws.String("it-s3app"),
				Details: &types.S3RepositoryDetails{
					BucketName:    aws.String(bucket),
					CodeArtifacts: &types.CodeArtifacts{SourceCodeArtifactsObjectKey: aws.String("code/src.zip")},
				},
			}},
		}},
	})
	require.NoError(t, err)

	crArn := review.CodeReview.CodeReviewArn

	require.Eventually(t, func() bool {
		d, descErr := client.DescribeCodeReview(ctx, &codegurureviewer.DescribeCodeReviewInput{CodeReviewArn: crArn})

		return descErr == nil && d.CodeReview.State == types.JobStateCompleted
	}, 2*time.Minute, time.Second)

	recs, err := client.ListRecommendations(ctx, &codegurureviewer.ListRecommendationsInput{CodeReviewArn: crArn})
	require.NoError(t, err)
	require.Len(t, recs.RecommendationSummaries, 1)
	assert.Equal(t, "sql-string-concatenation", aws.ToString(recs.RecommendationSummaries[0].RuleMetadata.RuleId))

	recID := recs.RecommendationSummaries[0].RecommendationId

	_, err = client.PutRecommendationFeedback(ctx, &codegurureviewer.PutRecommendationFeedbackInput{
		CodeReviewArn: crArn, RecommendationId: recID, Reactions: []types.Reaction{types.ReactionThumbsUp},
	})
	require.NoError(t, err)

	fb, err := client.DescribeRecommendationFeedback(ctx, &codegurureviewer.DescribeRecommendationFeedbackInput{
		CodeReviewArn: crArn, RecommendationId: recID,
	})
	require.NoError(t, err)
	assert.Equal(t, []types.Reaction{types.ReactionThumbsUp}, fb.RecommendationFeedback.Reactions)

	listed, err := client.ListRecommendationFeedback(ctx, &codegurureviewer.ListRecommendationFeedbackInput{
		CodeReviewArn: crArn,
	})
	require.NoError(t, err)
	assert.Len(t, listed.RecommendationFeedbackSummaries, 1)

	reviews, err := client.ListCodeReviews(ctx, &codegurureviewer.ListCodeReviewsInput{
		Type: types.TypeRepositoryAnalysis,
	})
	require.NoError(t, err)
	assert.NotEmpty(t, reviews.CodeReviewSummaries)

	_, err = client.TagResource(ctx, &codegurureviewer.TagResourceInput{
		ResourceArn: arn, Tags: map[string]string{"env": "it"},
	})
	require.NoError(t, err)

	tags, err := client.ListTagsForResource(ctx, &codegurureviewer.ListTagsForResourceInput{ResourceArn: arn})
	require.NoError(t, err)
	assert.Equal(t, "it", tags.Tags["env"])

	_, err = client.DisassociateRepository(ctx, &codegurureviewer.DisassociateRepositoryInput{AssociationArn: arn})
	require.NoError(t, err)

	_, err = client.DescribeCodeReview(ctx, &codegurureviewer.DescribeCodeReviewInput{
		CodeReviewArn: aws.String(aws.ToString(crArn) + "x"),
	})
	assert.NotEmpty(t, awsErrorCode(err))
}
