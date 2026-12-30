package rds

import (
	"cmp"
	"fmt"
	"net/url"
	"slices"
)

// CreateDBClusterEndpoint creates a custom endpoint for the given cluster.
func (b *InMemoryBackend) CreateDBClusterEndpoint(
	endpointID, clusterID, endpointType string,
	opts ClusterEndpointOptions,
) (*DBClusterEndpoint, error) {
	if endpointID == "" {
		return nil, fmt.Errorf("%w: DBClusterEndpointIdentifier must not be empty", ErrInvalidParameter)
	}
	if clusterID == "" {
		return nil, fmt.Errorf("%w: DBClusterIdentifier must not be empty", ErrInvalidParameter)
	}
	if endpointType == "" {
		endpointType = clusterEndpointAny
	}
	if err := validateClusterEndpointInput(endpointType, opts); err != nil {
		return nil, err
	}
	b.mu.Lock("CreateDBClusterEndpoint")
	defer b.mu.Unlock()
	if _, exists := b.clusterEndpoints.Get(endpointID); exists {
		return nil, fmt.Errorf("%w: cluster endpoint %s already exists", ErrClusterEndpointAlreadyExists, endpointID)
	}
	cluster, exists := b.clusterLocked(normalizeID(clusterID))
	if !exists {
		return nil, fmt.Errorf("%w: cluster %s not found", ErrClusterNotFound, clusterID)
	}
	if err := checkEndpointMembers(cluster, opts); err != nil {
		return nil, err
	}
	ep := &DBClusterEndpoint{
		OwnerAccountID:              b.caller,
		DBClusterEndpointIdentifier: endpointID,
		DBClusterIdentifier:         clusterID,
		DBClusterEndpointArn:        b.rdsARN("cluster-endpoint", endpointID),
		EndpointType:                endpointType,
		Status:                      instanceStatusAvailable,
		StaticMembers:               slices.Clone(opts.StaticMembers),
		ExcludedMembers:             slices.Clone(opts.ExcludedMembers),
		Endpoint: fmt.Sprintf(
			"%s.%s.%s.rds.amazonaws.com",
			endpointID,
			b.accountID,
			b.region,
		),
	}
	b.clusterEndpoints.Put(ep)
	b.syncClusterEndpointsLocked(b.clusterUnitLocked(clusterID))

	return b.endpointViewLocked(ep), nil
}

const (
	clusterEndpointReader = "READER"
	clusterEndpointWriter = "WRITER"
	clusterEndpointAny    = "ANY"
)

func validateClusterEndpointInput(endpointType string, opts ClusterEndpointOptions) error {
	switch endpointType {
	case clusterEndpointReader, clusterEndpointWriter, clusterEndpointAny:
	default:
		return fmt.Errorf("%w: EndpointType must be one of READER, WRITER, ANY", ErrInvalidParameter)
	}
	if len(opts.StaticMembers) > 0 && len(opts.ExcludedMembers) > 0 {
		return fmt.Errorf("%w: StaticMembers and ExcludedMembers can't both be specified",
			ErrInvalidParameterCombination)
	}

	return nil
}

// checkEndpointMembers requires every named member to be an instance of the cluster.
func checkEndpointMembers(cluster *DBCluster, opts ClusterEndpointOptions) error {
	for _, id := range slices.Concat(opts.StaticMembers, opts.ExcludedMembers) {
		if !slices.ContainsFunc(cluster.DBClusterMembers, func(m DBClusterMember) bool {
			return idEqual(m.DBInstanceIdentifier, id)
		}) {
			return fmt.Errorf("%w: instance %s is not a member of cluster %s",
				ErrInstanceNotFound, id, cluster.DBClusterIdentifier)
		}
	}

	return nil
}

// DescribeDBClusterEndpoints returns cluster endpoints, filtered by cluster or endpoint ID.
// DBClusterEndpointIdentifier is a filter like DBClusterIdentifier's matching below, not
// an existence check: real AWS declares no not-found error for it. DBClusterIdentifier is
// the opposite (gopherstack-l20u): it's the op's one declared error, DBClusterNotFoundFault,
// so a supplied-but-unknown cluster must fault rather than silently filter to empty; an
// omitted DBClusterIdentifier still lists all endpoints.
func (b *InMemoryBackend) DescribeDBClusterEndpoints(clusterID, endpointID string) ([]DBClusterEndpoint, error) {
	b.mu.RLock("DescribeDBClusterEndpoints")
	defer b.mu.RUnlock()
	if clusterID != "" {
		if _, exists := b.clusterLocked(normalizeID(clusterID)); !exists {
			return nil, fmt.Errorf("%w: cluster %s not found", ErrClusterNotFound, clusterID)
		}
	}
	result := make([]DBClusterEndpoint, 0, b.clusterEndpoints.Len())
	for _, ep := range viewOf(b.caller, b.clusterEndpoints).All() {
		// DBClusterIdentifier is a case-insensitive AWS identifier (see
		// normalizeID) even though DBClusterEndpointIdentifier -- this
		// table's own primary key -- is out of this fix's scope.
		if clusterID != "" && !idEqual(ep.DBClusterIdentifier, clusterID) {
			continue
		}
		if endpointID != "" && ep.DBClusterEndpointIdentifier != endpointID {
			continue
		}
		result = append(result, *b.endpointViewLocked(ep))
	}
	slices.SortFunc(result, func(a, b DBClusterEndpoint) int {
		if a.DBClusterEndpointIdentifier < b.DBClusterEndpointIdentifier {
			return -1
		}
		if a.DBClusterEndpointIdentifier > b.DBClusterEndpointIdentifier {
			return 1
		}

		return 0
	})

	return result, nil
}

// isKnownDBClusterEndpointFilterName reports whether name is a
// Filters.Filter.N.Name value AWS recognizes for DescribeDBClusterEndpoints
// (rds@v1.124.1 api_op_DescribeDBClusterEndpoints.go:41-50).
// "db-cluster-endpoint-custom-type" is accepted (to avoid rejecting an
// otherwise-valid client request) but this backend doesn't model a custom
// endpoint's reader/any sub-type separately from EndpointType, so it is not
// implemented as a match predicate, matching the existing DescribeDBInstances
// "domain" precedent (db_instances.go).
func isKnownDBClusterEndpointFilterName(name string) bool {
	switch name {
	case filterNameDBClusterEndpointType, filterNameDBClusterEndpointCustomType,
		filterNameDBClusterEndpointID, filterNameDBClusterEndpointStatus:
		return true
	default:
		return false
	}
}

// applyDBClusterEndpointFilters narrows endpoints per the AWS
// DescribeDBClusterEndpoints Filters contract: each filter ANDs together,
// and a filter's Values list is OR-matched against the corresponding
// endpoint field. An unrecognized filter name returns InvalidParameterValue,
// matching real AWS.
func applyDBClusterEndpointFilters(vals url.Values, endpoints []DBClusterEndpoint) ([]DBClusterEndpoint, error) {
	filters := parseDescribeFilters(vals)
	if len(filters) == 0 {
		return endpoints, nil
	}

	for name := range filters {
		if !isKnownDBClusterEndpointFilterName(name) {
			return nil, fmt.Errorf("%w: Unrecognized filter name: %s", ErrInvalidParameter, name)
		}
	}

	filtered := make([]DBClusterEndpoint, 0, len(endpoints))
	for _, ep := range endpoints {
		if matchesAllDBClusterEndpointFilters(ep, filters) {
			filtered = append(filtered, ep)
		}
	}

	return filtered, nil
}

func matchesAllDBClusterEndpointFilters(ep DBClusterEndpoint, filters map[string][]string) bool {
	for name, values := range filters {
		switch name {
		case filterNameDBClusterEndpointType:
			if !slices.Contains(values, ep.EndpointType) {
				return false
			}
		case filterNameDBClusterEndpointID:
			if !slices.Contains(values, ep.DBClusterEndpointIdentifier) {
				return false
			}
		case filterNameDBClusterEndpointStatus:
			if !slices.Contains(values, ep.Status) {
				return false
			}
		case filterNameDBClusterEndpointCustomType:
			// Not modeled; accept unconditionally.
		}
	}

	return true
}

// DeleteDBClusterEndpoint removes the given custom cluster endpoint.
func (b *InMemoryBackend) DeleteDBClusterEndpoint(endpointID string) (*DBClusterEndpoint, error) {
	b.mu.Lock("DeleteDBClusterEndpoint")
	defer b.mu.Unlock()
	ep, exists := viewOf(b.caller, b.clusterEndpoints).Get(endpointID)
	if !exists {
		return nil, fmt.Errorf("%w: cluster endpoint %s not found", ErrClusterEndpointNotFound, endpointID)
	}
	cp := b.endpointViewLocked(ep)
	b.closeEndpointListenerLocked(ep)
	b.clusterEndpoints.Delete(endpointID)
	delete(b.tags, b.rdsARN("cluster-endpoint", endpointID))

	return cp, nil
}

// ModifyDBClusterEndpoint modifies a custom DB cluster endpoint; supplying one member list replaces and
// clears the other.
func (b *InMemoryBackend) ModifyDBClusterEndpoint(
	endpointID, endpointType string,
	opts ClusterEndpointOptions,
) (*DBClusterEndpoint, error) {
	if endpointType != "" || len(opts.StaticMembers) > 0 || len(opts.ExcludedMembers) > 0 {
		if err := validateClusterEndpointInput(cmp.Or(endpointType, clusterEndpointAny), opts); err != nil {
			return nil, err
		}
	}
	b.mu.Lock("ModifyDBClusterEndpoint")
	defer b.mu.Unlock()
	ep, exists := viewOf(b.caller, b.clusterEndpoints).Get(endpointID)
	if !exists {
		return nil, fmt.Errorf("%w: cluster endpoint %s not found", ErrClusterEndpointNotFound, endpointID)
	}
	if cluster, ok := b.clusterUnscopedLocked(normalizeID(ep.DBClusterIdentifier)); ok {
		if err := checkEndpointMembers(cluster, opts); err != nil {
			return nil, err
		}
	}
	if endpointType != "" {
		ep.EndpointType = endpointType
	}
	switch {
	case len(opts.StaticMembers) > 0:
		ep.StaticMembers, ep.ExcludedMembers = slices.Clone(opts.StaticMembers), nil
	case len(opts.ExcludedMembers) > 0:
		ep.StaticMembers, ep.ExcludedMembers = nil, slices.Clone(opts.ExcludedMembers)
	}

	return b.endpointViewLocked(ep), nil
}
