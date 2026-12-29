package ec2

import (
	"encoding/xml"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/blackbirdworks/gopherstack/pkgs/logger"
)

const (
	supportHigh        = "high"
	supportMedium      = "medium"
	supportLow         = "low"
	supportUnsupported = "unsupported"

	supportUnitVCPUs     = "vcpus"
	supportUnitInstances = "instances"
	supportMarketSpot    = "spot"
	supportMarketOD      = "on-demand"

	supportMaxZones         = 10
	supportMaxTypes         = 50
	supportHighMultiple     = 3
	supportOnDemandBaseline = 100
	supportSpotBaseline     = 20
	supportMetadataPrefix   = "InstanceRequirementsWithMetadata."
)

// SupportabilityRow is the score of one instance type and zone.
type SupportabilityRow struct {
	ZoneID       string
	InstanceType string
	Score        string
}

// SupportabilityScores scores each type and zone against the requested amount.
// Held capacity is a fixed per-pool baseline plus available capacity reservations; live capacity is not consulted.
func (b *InMemoryBackend) SupportabilityScores(
	zoneIDs, instanceTypes []string, amount int, unit, market string,
) (string, []SupportabilityRow) {
	known := map[string]string{}
	for _, az := range b.DescribeAvailabilityZones(b.Region) {
		known[availabilityZoneID(az)] = az
	}

	b.mu.RLock("SupportabilityScores")
	defer b.mu.RUnlock()

	zoneIDs, instanceTypes = uniqueInOrder(zoneIDs), uniqueInOrder(instanceTypes)
	rows := make([]SupportabilityRow, 0, len(zoneIDs)*len(instanceTypes))
	totalHeld := 0

	for _, it := range instanceTypes {
		for _, zid := range zoneIDs {
			held, ok := b.heldCapacityLocked(known[zid], it, unit, market)
			if !ok {
				rows = append(rows, SupportabilityRow{ZoneID: zid, InstanceType: it, Score: supportUnsupported})

				continue
			}

			totalHeld += held
			rows = append(rows, SupportabilityRow{ZoneID: zid, InstanceType: it, Score: scoreFor(held, amount)})
		}
	}

	aggregate := supportUnsupported
	if totalHeld > 0 {
		aggregate = scoreFor(totalHeld, amount)
	}

	return aggregate, rows
}

func uniqueInOrder(in []string) []string {
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))

	for _, v := range in {
		if !seen[v] {
			seen[v] = true
			out = append(out, v)
		}
	}

	return out
}

// heldCapacityLocked returns the capacity held for a type in a zone, in the requested unit; ok is false when
// the zone is outside the region or the type is not in the catalog.
func (b *InMemoryBackend) heldCapacityLocked(az, instanceType, unit, market string) (int, bool) {
	spec, inCatalog := instanceTypeCatalog[instanceType]
	if !inCatalog || az == "" {
		return 0, false
	}

	held := supportOnDemandBaseline

	switch market {
	case supportMarketSpot:
		held = supportSpotBaseline
	default:
		for _, cr := range b.capacityReservations.All() {
			if cr.InstanceType == instanceType && cr.AvailabilityZone == az && cr.State == "active" {
				held += cr.AvailableInstanceCount
			}
		}
	}

	if unit == supportUnitVCPUs {
		held *= int(spec.vcpus)
	}

	return held, true
}

func scoreFor(held, amount int) string {
	switch {
	case held >= amount*supportHighMultiple:
		return supportHigh
	case held >= amount:
		return supportMedium
	default:
		return supportLow
	}
}

type supportabilityScoreItem struct {
	ZoneID       string `xml:"availabilityZoneId"`
	InstanceType string `xml:"instanceType"`
	Score        string `xml:"score"`
}

type getCapacityManagerSupportabilityScoresResponse struct {
	XMLName        xml.Name                  `xml:"GetCapacityManagerSupportabilityScoresResponse"`
	Xmlns          string                    `xml:"xmlns,attr"`
	RequestID      string                    `xml:"requestId"`
	AggregateScore string                    `xml:"aggregateScore"`
	Scores         []supportabilityScoreItem `xml:"capacityManagerSupportabilityScoreSet>item"`
}

func (h *Handler) handleGetCapacityManagerSupportabilityScores(vals url.Values, reqID string) (any, error) {
	amount64, err := strconv.ParseInt(vals.Get("CapacityAmount"), 10, 32)
	if err != nil || amount64 < 1 {
		return nil, fmt.Errorf("%w: CapacityAmount must be a positive 32-bit integer", ErrInvalidParameter)
	}

	amount := int(amount64)

	unit, market := vals.Get("CapacityUnit"), vals.Get("MarketType")
	if unit != supportUnitVCPUs && unit != supportUnitInstances {
		return nil, fmt.Errorf("%w: invalid value %q for CapacityUnit", ErrInvalidParameter, unit)
	}

	if market != supportMarketOD && market != supportMarketSpot {
		return nil, fmt.Errorf("%w: invalid value %q for MarketType", ErrInvalidParameter, market)
	}

	zones := parseMemberList(vals, "CapacityAvailabilityZoneId")
	if len(zones) == 0 || len(zones) > supportMaxZones {
		return nil, fmt.Errorf(
			"%w: CapacityAvailabilityZoneIds must hold 1 to %d zones",
			ErrInvalidParameter,
			supportMaxZones,
		)
	}

	types, err := h.supportabilityTypes(vals)
	if err != nil {
		return nil, err
	}

	logger.Load(h.svcCtx).
		Info("ec2 supportability scores use type availability and reservations, not live capacity",
			"zones", len(zones), "instanceTypes", len(types))

	aggregate, rows := h.Backend.SupportabilityScores(zones, types, amount, unit, market)

	resp := &getCapacityManagerSupportabilityScoresResponse{
		Xmlns:          ec2XMLNS,
		RequestID:      reqID,
		AggregateScore: aggregate,
	}
	for _, r := range rows {
		resp.Scores = append(
			resp.Scores,
			supportabilityScoreItem(r),
		)
	}

	return resp, nil
}

func (h *Handler) supportabilityTypes(vals url.Values) ([]string, error) {
	types := parseMemberList(vals, "InstanceType")

	hasReqs := false

	for k := range vals {
		if strings.HasPrefix(k, supportMetadataPrefix) {
			hasReqs = true

			break
		}
	}

	switch {
	case len(types) > 0 && hasReqs, len(types) == 0 && !hasReqs:
		return nil, fmt.Errorf(
			"%w: specify either InstanceTypes or InstanceRequirementsWithMetadata",
			ErrInvalidParameter,
		)
	case len(types) > supportMaxTypes:
		return nil, fmt.Errorf("%w: InstanceTypes holds at most %d types", ErrInvalidParameter, supportMaxTypes)
	case hasReqs:
		inner := url.Values{}

		for k, v := range vals {
			if rest, ok := strings.CutPrefix(k, supportMetadataPrefix); ok {
				inner[rest] = v
			}
		}

		q, err := parseInstanceRequirementsQuery(inner)
		if err != nil {
			return nil, err
		}

		types = h.Backend.GetInstanceTypesFromInstanceRequirements(q)
	}

	return slices.Clone(types), nil
}
