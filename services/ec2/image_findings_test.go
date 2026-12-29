package ec2_test

import (
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	ec2sdk "github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/ec2"
)

type fakeFindings map[string][]ec2.ImageFindingRecord

func (f fakeFindings) ImageFindings(_, id string) ([]ec2.ImageFindingRecord, bool) {
	r, ok := f[id]

	return r, ok
}

func TestGetImageFindings(t *testing.T) {
	t.Parallel()

	seen := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

	tests := []struct {
		name      string
		imageID   string
		wantCode  string
		wantCount int
		max       int32
	}{
		{name: "findings", imageID: "{first}", wantCount: 2},
		{name: "paged", imageID: "{first}", max: 1, wantCount: 1},
		{name: "unscanned image", imageID: "{second}"},
		{name: "unknown image", imageID: "ami-0123456789abcdef0", wantCode: "InvalidAMIID.NotFound"},
		{name: "malformed id", imageID: "snap-1", wantCode: "InvalidAMIID.Malformed"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			h := ec2.NewHandler(ec2.NewInMemoryBackend("000000000000", "us-east-1"))
			client := newTestEC2Client(t, h)

			imgs, err := client.DescribeImages(t.Context(), &ec2sdk.DescribeImagesInput{})
			require.NoError(t, err)
			require.GreaterOrEqual(t, len(imgs.Images), 2)

			first, second := aws.ToString(imgs.Images[0].ImageId), aws.ToString(imgs.Images[1].ImageId)
			h.SetImageFindingsProvider(fakeFindings{first: {
				{Title: "CVE-1", SeverityLabel: "high", Score: 7.5, FirstObservedAt: seen, UpdatedAt: seen,
					Paths: []string{"/usr/bin/a"}, FixAvailable: true, SnapshotID: "snap-1"},
				{Title: "CVE-2", SeverityLabel: "low", FirstObservedAt: seen, UpdatedAt: seen},
			}})

			id := map[string]string{"{first}": first, "{second}": second}[tt.imageID]
			if id == "" {
				id = tt.imageID
			}

			in := &ec2sdk.GetImageFindingsInput{ImageId: aws.String(id)}
			if tt.max > 0 {
				in.MaxResults = aws.Int32(tt.max)
			}

			out, err := client.GetImageFindings(t.Context(), in)
			if tt.wantCode != "" {
				apiErr, ok := errors.AsType[smithy.APIError](err)
				require.True(t, ok)
				assert.Equal(t, tt.wantCode, apiErr.ErrorCode())

				return
			}

			require.NoError(t, err)
			assert.Len(t, out.ImageFindings, tt.wantCount)

			if tt.max > 0 {
				assert.NotNil(t, out.NextToken)
			}

			if tt.wantCount > 0 {
				f := out.ImageFindings[0]
				assert.Equal(t, "CVE-1", aws.ToString(f.Title))
				assert.EqualValues(t, "high", f.SeverityLabel)
				assert.InDelta(t, 7.5, aws.ToFloat64(f.Score), 0.001)
				assert.Equal(t, []string{"/usr/bin/a"}, f.Paths)
				assert.True(t, aws.ToBool(f.FixAvailable))
				assert.True(t, f.FirstObservedAt.Equal(seen))
			}
		})
	}
}
