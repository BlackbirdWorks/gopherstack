package ec2_test

import (
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ec2sdk "github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/ec2"
)

func TestRunInstances_InstanceTypeAndImageValidation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		instanceType string
		imageID      string
		wantCode     string
		strict       bool
	}{
		{name: "known type", instanceType: "m5.large"},
		{name: "unknown type", instanceType: "zz9.mega", wantCode: "InvalidParameterValue"},
		{name: "well formed but not an instance type", instanceType: "t2.gigantic", wantCode: "InvalidParameterValue"},
		{name: "synthetic image by default", instanceType: "t3.micro", imageID: "ami-0123456789abcdef0"},
		{name: "synthetic image when strict", instanceType: "t3.micro", imageID: "ami-0123456789abcdef0",
			strict: true, wantCode: "InvalidAMIID.NotFound"},
		{name: "registered image when strict", instanceType: "t3.micro", strict: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			h := ec2.NewHandler(ec2.NewInMemoryBackend("000000000000", "us-east-1"))
			h.SetStrictImageIDs(tt.strict)
			client := newTestEC2Client(t, h)

			imageID := tt.imageID
			if imageID == "" {
				imgs, err := client.DescribeImages(t.Context(), &ec2sdk.DescribeImagesInput{})
				require.NoError(t, err)
				require.NotEmpty(t, imgs.Images)

				imageID = aws.ToString(imgs.Images[0].ImageId)
			}

			_, err := client.RunInstances(t.Context(), &ec2sdk.RunInstancesInput{
				ImageId: aws.String(imageID), InstanceType: ec2sdkType(tt.instanceType),
				MinCount: aws.Int32(1), MaxCount: aws.Int32(1),
			})
			if tt.wantCode == "" {
				require.NoError(t, err)

				return
			}

			require.Error(t, err)

			apiErr, ok := errors.AsType[smithy.APIError](err)
			require.True(t, ok)
			assert.Equal(t, tt.wantCode, apiErr.ErrorCode())
		})
	}
}

func ec2sdkType(s string) ec2types.InstanceType { return ec2types.InstanceType(s) }
