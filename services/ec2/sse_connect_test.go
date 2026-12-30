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

func TestTransitGatewaySseConnectAttachment(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		wantState ec2types.TransitGatewayAttachmentState
		wantCode  string
		accept    bool
		twice     bool
		unknownID bool
	}{
		{name: "accept", accept: true, wantState: ec2types.TransitGatewayAttachmentStateAvailable},
		{name: "reject", wantState: ec2types.TransitGatewayAttachmentStateRejected},
		{name: "accept twice", accept: true, twice: true, wantCode: "IncorrectState"},
		{name: "unknown attachment", unknownID: true, wantCode: "InvalidTransitGatewayAttachmentID.NotFound"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			be := ec2.NewInMemoryBackend("000000000000", "us-east-1")
			client := newTestEC2Client(t, ec2.NewHandler(be))

			tgw, err := be.CreateTransitGateway(ec2.CreateTransitGatewayParams{})
			require.NoError(t, err)

			att, err := be.SeedSseConnectAttachment(tgw.ID, "sse-1")
			require.NoError(t, err)

			id := att.TransitGatewayAttachmentID
			if tt.unknownID {
				id = "tgw-attach-0123456789abcdef0"
			}

			call := func() (*ec2types.TransitGatewayAttachment, error) {
				if tt.accept {
					out, callErr := client.AcceptTransitGatewaySseConnectAttachment(
						t.Context(),
						&ec2sdk.AcceptTransitGatewaySseConnectAttachmentInput{
							TransitGatewayAttachmentId: aws.String(id),
						},
					)
					if callErr != nil {
						return nil, callErr
					}

					return out.TransitGatewayAttachment, nil
				}

				out, callErr := client.RejectTransitGatewaySseConnectAttachment(t.Context(),
					&ec2sdk.RejectTransitGatewaySseConnectAttachmentInput{TransitGatewayAttachmentId: aws.String(id)})
				if callErr != nil {
					return nil, callErr
				}

				return out.TransitGatewayAttachment, nil
			}

			got, err := call()
			if tt.twice {
				require.NoError(t, err)

				got, err = call()
			}

			if tt.wantCode != "" {
				apiErr, ok := errors.AsType[smithy.APIError](err)
				require.True(t, ok)
				assert.Equal(t, tt.wantCode, apiErr.ErrorCode())

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantState, got.State)
			assert.Equal(t, ec2types.TransitGatewayAttachmentResourceTypeSseConnect, got.ResourceType)
			assert.Equal(t, id, aws.ToString(got.TransitGatewayAttachmentId))

			desc, err := client.DescribeTransitGatewayAttachments(
				t.Context(),
				&ec2sdk.DescribeTransitGatewayAttachmentsInput{
					TransitGatewayAttachmentIds: []string{id},
				},
			)
			require.NoError(t, err)
			require.Len(t, desc.TransitGatewayAttachments, 1)
			assert.Equal(t, tt.wantState, desc.TransitGatewayAttachments[0].State)
		})
	}
}
