package ec2

import (
	"encoding/xml"
	"fmt"
	"net/url"
	"strconv"
	"time"

	"github.com/blackbirdworks/gopherstack/pkgs/page"
)

const (
	imageFindingsDefaultPage = 100
	imageFindingsMaxPage     = 1000
	imageFindingsMaxPaths    = 10
)

// ImageFindingRecord is one Inspector finding recorded against an AMI.
type ImageFindingRecord struct {
	FirstObservedAt time.Time
	UpdatedAt       time.Time
	Title           string
	SeverityLabel   string
	SnapshotID      string
	Paths           []string
	Score           float64
	FixAvailable    bool
}

// ImageFindingsProvider reads Inspector's findings for an AMI; scanned is false when Inspector has not scanned it.
type ImageFindingsProvider interface {
	ImageFindings(region, imageID string) (findings []ImageFindingRecord, scanned bool)
}

// SetImageFindingsProvider wires the Inspector-backed findings source; call it before serving.
func (h *Handler) SetImageFindingsProvider(p ImageFindingsProvider) { h.hooks.imageFindings.Store(&p) }

type imageFindingItem struct {
	FirstObservedAt string   `xml:"firstObservedAt"`
	UpdatedAt       string   `xml:"updatedAt"`
	Title           string   `xml:"title"`
	SeverityLabel   string   `xml:"severityLabel"`
	SnapshotID      string   `xml:"snapshotId,omitempty"`
	Paths           []string `xml:"pathSet>item"`
	Score           float64  `xml:"score"`
	FixAvailable    bool     `xml:"fixAvailable"`
}

type getImageFindingsResponse struct {
	XMLName   xml.Name           `xml:"GetImageFindingsResponse"`
	Xmlns     string             `xml:"xmlns,attr"`
	RequestID string             `xml:"requestId"`
	NextToken string             `xml:"nextToken,omitempty"`
	Findings  []imageFindingItem `xml:"imageFindingSet>item"`
}

func (h *Handler) handleGetImageFindings(vals url.Values, reqID string) (any, error) {
	imageID := vals.Get("ImageId")
	if err := requireParam("ImageId", imageID); err != nil {
		return nil, err
	}

	if err := requireIDPrefix([]string{imageID}, "ami-", ErrMalformedAMIID); err != nil {
		return nil, err
	}

	limit := 0

	if v := vals.Get("MaxResults"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > imageFindingsMaxPage {
			return nil, fmt.Errorf("%w: MaxResults must be between 1 and %d", ErrInvalidParameter, imageFindingsMaxPage)
		}

		limit = n
	}

	if tok := vals.Get("NextToken"); tok != "" && page.DecodeHMACToken(tok, ec2PaginationSalt) == 0 {
		return nil, fmt.Errorf("%w: the pagination token is not valid", ErrInvalidPaginationToken)
	}

	if err := h.requireRegisteredImageID(imageID); err != nil {
		return nil, err
	}

	if err := h.requireImageUsable(vals, imageID); err != nil {
		return nil, err
	}

	var records []ImageFindingRecord

	if p := h.hooks.imageFindings.Load(); p != nil {
		records, _ = (*p).ImageFindings(h.Region, imageID)
	}

	pg := page.NewHMAC(records, vals.Get("NextToken"), ec2PaginationSalt, limit, imageFindingsDefaultPage)

	resp := &getImageFindingsResponse{Xmlns: ec2XMLNS, RequestID: reqID, NextToken: pg.Next}
	for _, r := range pg.Data {
		paths := r.Paths
		if len(paths) > imageFindingsMaxPaths {
			paths = paths[:imageFindingsMaxPaths]
		}

		resp.Findings = append(resp.Findings, imageFindingItem{
			FirstObservedAt: r.FirstObservedAt.UTC().
				Format(time.RFC3339),
			UpdatedAt: r.UpdatedAt.UTC().Format(time.RFC3339),
			Title:     r.Title, SeverityLabel: r.SeverityLabel, SnapshotID: r.SnapshotID, Paths: paths,
			Score: r.Score, FixAvailable: r.FixAvailable,
		})
	}

	return resp, nil
}

func (h *Handler) requireRegisteredImageID(imageID string) error {
	for _, img := range h.Backend.DescribeImages() {
		if img.ImageID == imageID {
			return nil
		}
	}

	return fmt.Errorf("%w: The image id '[%s]' does not exist", ErrImageNotFound, imageID)
}

func registerImageFindingsOps(h *Handler, ops map[string]ec2ActionFn) {
	ops["GetImageFindings"] = h.handleGetImageFindings
}

func imageFindingsSupportedOperations() []string { return []string{"GetImageFindings"} }
