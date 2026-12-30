package neptune

import (
	"context"
	"encoding/xml"
	"fmt"
	"net/url"
	"strconv"

	"github.com/blackbirdworks/gopherstack/pkgs/page"
)

const (
	serverlessPlatformVersion = "1"
	serverlessMinNCU          = 1.0
	serverlessMaxNCU          = 128.0
	minServerlessMaxRecords   = 20
	maxServerlessMaxRecords   = 100
	platformStatusEnabled     = "enabled"
)

// ServerlessPlatformVersion is one Serverless v2 platform version of an engine.
type ServerlessPlatformVersion struct {
	Engine      string
	Version     string
	Description string
	Status      string
	MinCapacity float64
	MaxCapacity float64
	IsDefault   bool
}

// describeServerlessV2PlatformVersions lists the platform versions for the neptune engine.
func describeServerlessV2PlatformVersions(
	engine, version string,
	defaultOnly, includeAll bool,
) []ServerlessPlatformVersion {
	all := []ServerlessPlatformVersion{{
		Engine:      neptuneEngine,
		Version:     serverlessPlatformVersion,
		Description: "Amazon Neptune Serverless platform version " + serverlessPlatformVersion,
		Status:      platformStatusEnabled,
		MinCapacity: serverlessMinNCU,
		MaxCapacity: serverlessMaxNCU,
		IsDefault:   true,
	}}

	out := make([]ServerlessPlatformVersion, 0, len(all))

	for _, v := range all {
		switch {
		case engine != "" && v.Engine != engine,
			version != "" && v.Version != version,
			defaultOnly && !v.IsDefault,
			!includeAll && v.Status != platformStatusEnabled:
			continue
		}

		out = append(out, v)
	}

	return out
}

func (h *Handler) handleDescribeServerlessV2PlatformVersions(_ context.Context, vals url.Values) (any, error) {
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

	versions := describeServerlessV2PlatformVersions(
		vals.Get("Engine"),
		vals.Get(
			"ServerlessV2PlatformVersion",
		),
		vals.Get("DefaultOnly") == formTrue,
		vals.Get("IncludeAll") == formTrue,
	)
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
		Xmlns: neptuneXMLNS,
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
