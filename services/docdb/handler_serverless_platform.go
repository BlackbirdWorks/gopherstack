package docdb

import (
	"context"
	"encoding/xml"
	"fmt"
	"net/url"
	"strconv"

	"github.com/blackbirdworks/gopherstack/pkgs/page"
)

const (
	minServerlessMaxRecords = 20
	maxServerlessMaxRecords = 100
)

func (h *Handler) handleDescribeServerlessV2PlatformVersions(ctx context.Context, vals url.Values) (any, error) {
	limit := maxServerlessMaxRecords

	if s := vals.Get("MaxRecords"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < minServerlessMaxRecords || n > maxServerlessMaxRecords {
			return nil, fmt.Errorf("%w: MaxRecords must be between %d and %d",
				ErrInvalidParameter, minServerlessMaxRecords, maxServerlessMaxRecords)
		}

		limit = n
	}

	if err := page.ValidateToken(vals.Get("Marker")); err != nil {
		return nil, fmt.Errorf("%w: invalid Marker", ErrInvalidParameter)
	}

	versions := h.Backend.DescribeServerlessV2PlatformVersions(ctx, vals.Get("Engine"),
		vals.Get("ServerlessV2PlatformVersion"), vals.Get("DefaultOnly") == stringTrue,
		vals.Get("IncludeAll") == stringTrue)
	p := page.New(versions, vals.Get("Marker"), limit, maxServerlessMaxRecords)

	members := make([]xmlServerlessPlatformVersion, 0, len(p.Data))
	for _, v := range p.Data {
		members = append(members, xmlServerlessPlatformVersion{
			Engine:      v.Engine,
			IsDefault:   v.IsDefault,
			Version:     v.Version,
			Description: v.Description,
			Status:      v.Status,
			Features:    xmlServerlessFeatures{MinCapacity: v.MinCapacity, MaxCapacity: v.MaxCapacity},
		})
	}

	return &describeServerlessPlatformVersionsResponse{
		Xmlns: docdbXMLNS,
		Result: describeServerlessPlatformVersionsResult{
			Marker:   p.Next,
			Versions: xmlServerlessPlatformVersionList{Members: members},
		},
	}, nil
}

type xmlServerlessFeatures struct {
	MinCapacity float64 `xml:"MinCapacity"`
	MaxCapacity float64 `xml:"MaxCapacity"`
}

type xmlServerlessPlatformVersion struct {
	Engine      string                `xml:"Engine"`
	Version     string                `xml:"ServerlessV2PlatformVersion"`
	Description string                `xml:"ServerlessV2PlatformVersionDescription"`
	Status      string                `xml:"Status"`
	Features    xmlServerlessFeatures `xml:"ServerlessV2FeaturesSupport"`
	IsDefault   bool                  `xml:"IsDefault"`
}

type xmlServerlessPlatformVersionList struct {
	Members []xmlServerlessPlatformVersion `xml:"ServerlessV2PlatformVersionInfo"`
}

type describeServerlessPlatformVersionsResult struct {
	Marker   string                           `xml:"Marker,omitempty"`
	Versions xmlServerlessPlatformVersionList `xml:"ServerlessV2PlatformVersions"`
}

type describeServerlessPlatformVersionsResponse struct {
	XMLName xml.Name                                 `xml:"DescribeServerlessV2PlatformVersionsResponse"`
	Xmlns   string                                   `xml:"xmlns,attr"`
	Result  describeServerlessPlatformVersionsResult `xml:"DescribeServerlessV2PlatformVersionsResult"`
}
