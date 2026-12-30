package ec2

import (
	"encoding/xml"
	"fmt"
	"net/url"
	"time"

	"github.com/blackbirdworks/gopherstack/pkgs/awsid"
)

const (
	tgwStateRejected          = "rejected"
	tgwResourceTypeSseConnect = "sse-connect"
)

// TransitGatewaySseConnectAttachment is an SSE Connect attachment. Only a Security Service Edge provider creates one;
// the SDK has no create operation, so the emulator seeds them with SeedSseConnectAttachment.
type TransitGatewaySseConnectAttachment struct {
	CreationTime               time.Time `json:"creationTime,omitzero"`
	TransitGatewayAttachmentID string    `json:"transitGatewayAttachmentId,omitempty"`
	TransitGatewayID           string    `json:"transitGatewayId,omitempty"`
	ResourceID                 string    `json:"resourceId,omitempty"`
	ResourceOwnerID            string    `json:"resourceOwnerId,omitempty"`
	State                      string    `json:"state,omitempty"`
}

func tgwSseAttachmentsKeyFn(v *TransitGatewaySseConnectAttachment) string {
	return v.TransitGatewayAttachmentID
}

// SeedSseConnectAttachment records an attachment awaiting acceptance on a transit gateway and returns a copy.
func (b *InMemoryBackend) SeedSseConnectAttachment(
	transitGatewayID, resourceID string,
) (*TransitGatewaySseConnectAttachment, error) {
	b.mu.Lock("SeedSseConnectAttachment")
	defer b.mu.Unlock()

	if _, ok := b.transitGateways.Get(transitGatewayID); !ok {
		return nil, fmt.Errorf("%w: %s", ErrTransitGatewayNotFound, transitGatewayID)
	}

	att := &TransitGatewaySseConnectAttachment{
		TransitGatewayAttachmentID: awsid.New("tgw-attach-"),
		TransitGatewayID:           transitGatewayID,
		ResourceID:                 resourceID,
		ResourceOwnerID:            b.AccountID,
		State:                      tgwStatePendingAcceptance,
		CreationTime:               time.Now().UTC(),
	}
	b.tgwSseAttachments.Put(att)

	cp := *att

	return &cp, nil
}

func (b *InMemoryBackend) sseAttachmentSummariesLocked(filter map[string]bool) []*TransitGatewayAttachmentSummary {
	var out []*TransitGatewayAttachmentSummary

	for _, att := range b.tgwSseAttachments.All() {
		if len(filter) > 0 && !filter[att.TransitGatewayAttachmentID] {
			continue
		}

		out = append(out, &TransitGatewayAttachmentSummary{
			TransitGatewayAttachmentID: att.TransitGatewayAttachmentID,
			TransitGatewayID:           att.TransitGatewayID,
			ResourceID:                 att.ResourceID,
			ResourceType:               tgwResourceTypeSseConnect,
			State:                      att.State,
		})
	}

	return out
}

func (b *InMemoryBackend) resolveSseConnectAttachment(id, to string) (*TransitGatewaySseConnectAttachment, error) {
	if id == "" {
		return nil, fmt.Errorf("%w: TransitGatewayAttachmentId is required", ErrInvalidParameter)
	}

	b.mu.Lock("ResolveSseConnectAttachment")
	defer b.mu.Unlock()

	att, ok := b.tgwSseAttachments.Get(id)
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrTransitGatewayAttachmentNotFound, id)
	}

	if att.State != tgwStatePendingAcceptance {
		return nil, fmt.Errorf(
			"%w: Transit gateway attachment %s is in invalid state: %s",
			ErrIncorrectState,
			id,
			att.State,
		)
	}

	att.State = to
	cp := *att

	return &cp, nil
}

// AcceptTransitGatewaySseConnectAttachment moves a pending attachment to available.
func (b *InMemoryBackend) AcceptTransitGatewaySseConnectAttachment(
	id string,
) (*TransitGatewaySseConnectAttachment, error) {
	return b.resolveSseConnectAttachment(id, stateAvailable)
}

// RejectTransitGatewaySseConnectAttachment moves a pending attachment to rejected.
func (b *InMemoryBackend) RejectTransitGatewaySseConnectAttachment(
	id string,
) (*TransitGatewaySseConnectAttachment, error) {
	return b.resolveSseConnectAttachment(id, tgwStateRejected)
}

type sseConnectAttachmentItem struct {
	TransitGatewayAttachmentID string          `xml:"transitGatewayAttachmentId"`
	TransitGatewayID           string          `xml:"transitGatewayId"`
	ResourceOwnerID            string          `xml:"resourceOwnerId"`
	ResourceType               string          `xml:"resourceType"`
	ResourceID                 string          `xml:"resourceId"`
	State                      string          `xml:"state"`
	CreationTime               string          `xml:"creationTime"`
	TagSet                     []simpleTagItem `xml:"tagSet>item"`
}

type sseConnectAttachmentResponse struct {
	XMLName    xml.Name
	Xmlns      string                   `xml:"xmlns,attr"`
	RequestID  string                   `xml:"requestId"`
	Attachment sseConnectAttachmentItem `xml:"transitGatewayAttachment"`
}

func (h *Handler) sseConnectResponse(
	root string, att *TransitGatewaySseConnectAttachment, reqID string,
) *sseConnectAttachmentResponse {
	return &sseConnectAttachmentResponse{
		XMLName: xml.Name{Local: root}, Xmlns: ec2XMLNS, RequestID: reqID,
		Attachment: sseConnectAttachmentItem{
			TransitGatewayAttachmentID: att.TransitGatewayAttachmentID, TransitGatewayID: att.TransitGatewayID,
			ResourceOwnerID: att.ResourceOwnerID, ResourceType: tgwResourceTypeSseConnect, ResourceID: att.ResourceID,
			State: att.State, CreationTime: att.CreationTime.UTC().Format(timeLayoutISO),
			TagSet: tagItemsFromMap(h.Backend.TagsForResource(att.TransitGatewayAttachmentID)),
		},
	}
}

func (h *Handler) handleAcceptTransitGatewaySseConnectAttachment(vals url.Values, reqID string) (any, error) {
	att, err := h.Backend.AcceptTransitGatewaySseConnectAttachment(vals.Get("TransitGatewayAttachmentId"))
	if err != nil {
		return nil, err
	}

	return h.sseConnectResponse("AcceptTransitGatewaySseConnectAttachmentResponse", att, reqID), nil
}

func (h *Handler) handleRejectTransitGatewaySseConnectAttachment(vals url.Values, reqID string) (any, error) {
	att, err := h.Backend.RejectTransitGatewaySseConnectAttachment(vals.Get("TransitGatewayAttachmentId"))
	if err != nil {
		return nil, err
	}

	return h.sseConnectResponse("RejectTransitGatewaySseConnectAttachmentResponse", att, reqID), nil
}
