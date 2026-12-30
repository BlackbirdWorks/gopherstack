package integration_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ec2sdk "github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIntegration_EC2_SseConnectAttachmentUnknownID(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	client := createEC2Client(t)
	id := aws.String("tgw-attach-0123456789abcdef0")

	tests := []struct {
		call func() error
		name string
	}{
		{name: "accept", call: func() error {
			_, err := client.AcceptTransitGatewaySseConnectAttachment(t.Context(),
				&ec2sdk.AcceptTransitGatewaySseConnectAttachmentInput{TransitGatewayAttachmentId: id})

			return err
		}},
		{name: "reject", call: func() error {
			_, err := client.RejectTransitGatewaySseConnectAttachment(t.Context(),
				&ec2sdk.RejectTransitGatewaySseConnectAttachmentInput{TransitGatewayAttachmentId: id})

			return err
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := tt.call()
			require.Error(t, err)
			assert.Equal(t, "InvalidTransitGatewayAttachmentID.NotFound", awsErrorCode(err))
		})
	}
}
