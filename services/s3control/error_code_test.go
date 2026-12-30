package s3control_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	s3csdk "github.com/aws/aws-sdk-go-v2/service/s3control"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/s3control"
)

func TestBackendErrorCodeAndMessage(t *testing.T) {
	t.Parallel()

	tests := []struct {
		call     func(c *s3csdk.Client) error
		name     string
		wantCode string
		wantMsg  string
	}{
		{
			name: "suffix wrapped sentinel",
			call: func(c *s3csdk.Client) error {
				_, err := c.UpdateJobPriority(t.Context(), &s3csdk.UpdateJobPriorityInput{
					AccountId: aws.String(createTagsTestAccountID), JobId: aws.String("j"), Priority: -1,
				})

				return err
			},
			wantCode: "BadRequestException",
			wantMsg:  "priority must be non-negative",
		},
		{
			name: "prefix wrapped sentinel",
			call: func(c *s3csdk.Client) error {
				_, err := c.GetBucketTagging(t.Context(), &s3csdk.GetBucketTaggingInput{
					AccountId: aws.String(createTagsTestAccountID), Bucket: aws.String("missing"),
				})

				return err
			},
			wantCode: "NoSuchBucket",
			wantMsg:  "missing",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := s3control.NewInMemoryBackendWithConfig(createTagsTestAccountID, createTagsTestRegion)
			err := tt.call(newTestS3ControlClient(t, s3control.NewHandler(b)))

			var apiErr smithy.APIError
			require.ErrorAs(t, err, &apiErr)
			assert.Equal(t, tt.wantCode, apiErr.ErrorCode())
			assert.Contains(t, apiErr.ErrorMessage(), tt.wantMsg)
		})
	}
}
