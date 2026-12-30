package rds

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/blackbirdworks/gopherstack/pkgs/arn"
)

// proxyRandSuffix generates an 8-character random hex suffix for proxy endpoints.
func proxyRandSuffix() string {
	buf := make([]byte, proxyRandSuffixBytes)
	if _, err := rand.Read(buf); err != nil {
		return "00000000"
	}

	return hex.EncodeToString(buf)
}

// DBProxy represents an RDS DB proxy.
type DBProxy struct {
	OwnerAccountID              string               `json:"ownerAccountID,omitempty"`
	CreatedDate                 time.Time            `json:"createdDate"`
	UpdatedDate                 time.Time            `json:"updatedDate"`
	DefaultAuthScheme           string               `json:"defaultAuthScheme,omitempty"`
	RoleARN                     string               `json:"roleArn"`
	Endpoint                    string               `json:"endpoint"`
	EngineFamily                string               `json:"engineFamily"`
	DBProxyARN                  string               `json:"dbProxyArn"`
	DBProxyName                 string               `json:"dbProxyName"`
	TargetConnectionNetworkType string               `json:"targetConnectionNetworkType,omitempty"`
	EndpointNetworkType         string               `json:"endpointNetworkType,omitempty"`
	Status                      string               `json:"status"`
	VpcSubnetIDs                []string             `json:"vpcSubnetIds"`
	Auth                        []UserAuthConfig     `json:"auth"`
	VpcSecurityGroupIDs         []string             `json:"vpcSecurityGroupIds"`
	ConnectionPoolConfig        ConnectionPoolConfig `json:"connectionPoolConfig"`
	IdleClientTimeout           int                  `json:"idleClientTimeout"`
	DebugLogging                bool                 `json:"debugLogging"`
	RequireTLS                  bool                 `json:"requireTls"`
}

// UserAuthConfig holds authentication details for a DB proxy.
type UserAuthConfig struct {
	AuthScheme  string `json:"authScheme"`
	Description string `json:"description"`
	IAMAuth     string `json:"iamAuth"`
	SecretARN   string `json:"secretArn"`
	UserName    string `json:"userName"`
}

// ConnectionPoolConfig holds connection pooling parameters for a proxy target group.
type ConnectionPoolConfig struct {
	InitQuery                 string   `json:"initQuery"`
	SessionPinningFilters     []string `json:"sessionPinningFilters"`
	ConnectionBorrowTimeout   int      `json:"connectionBorrowTimeout"`
	MaxConnectionsPercent     int      `json:"maxConnectionsPercent"`
	MaxIdleConnectionsPercent int      `json:"maxIdleConnectionsPercent"`
}

// DBProxyTarget represents a single target within a DB proxy target group.
type DBProxyTarget struct {
	TargetARN        string `json:"targetArn"`
	Endpoint         string `json:"endpoint"`
	TrackedClusterID string `json:"trackedClusterId"`
	RdsResourceID    string `json:"rdsResourceId"`
	Type             string `json:"type"`
	Role             string `json:"role"`
	TargetHealth     string `json:"targetHealth"`
	Port             int    `json:"port"`
}

// DBProxyTargetGroup represents a group of targets for a DB proxy.
type DBProxyTargetGroup struct {
	OwnerAccountID       string               `json:"ownerAccountID,omitempty"`
	CreatedDate          time.Time            `json:"createdDate"`
	UpdatedDate          time.Time            `json:"updatedDate"`
	DBProxyName          string               `json:"dbProxyName"`
	TargetGroupName      string               `json:"targetGroupName"`
	TargetGroupARN       string               `json:"targetGroupArn"`
	Status               string               `json:"status"`
	ConnectionPoolConfig ConnectionPoolConfig `json:"connectionPoolConfig"`
	IsDefault            bool                 `json:"isDefault"`
}

// DBProxyEndpoint represents a custom endpoint for a DB proxy.
type DBProxyEndpoint struct {
	OwnerAccountID      string    `json:"ownerAccountID,omitempty"`
	CreatedDate         time.Time `json:"createdDate"`
	DBProxyEndpointName string    `json:"dbProxyEndpointName"`
	DBProxyEndpointARN  string    `json:"dbProxyEndpointArn"`
	DBProxyName         string    `json:"dbProxyName"`
	Status              string    `json:"status"`
	VpcID               string    `json:"vpcId"`
	Endpoint            string    `json:"endpoint"`
	TargetRole          string    `json:"targetRole"`
	EndpointNetworkType string    `json:"endpointNetworkType,omitempty"`
	VpcSecurityGroupIDs []string  `json:"vpcSecurityGroupIds"`
	VpcSubnetIDs        []string  `json:"vpcSubnetIds"`
	IsDefault           bool      `json:"isDefault"`
}

// CreateDBProxy creates a new RDS DB proxy.
func (b *InMemoryBackend) CreateDBProxy(
	name, engineFamily, roleARN string,
	auth []UserAuthConfig,
	vpcSubnetIDs, vpcSecurityGroupIDs []string,
	defaultAuthScheme, endpointNetworkType, targetConnectionNetworkType string,
) (*DBProxy, error) {
	b.mu.Lock("CreateDBProxy")
	defer b.mu.Unlock()

	if _, exists := b.proxies.Get(name); exists {
		return nil, fmt.Errorf("%w: %s", ErrDBProxyAlreadyExists, name)
	}

	proxy := &DBProxy{
		OwnerAccountID:              b.caller,
		DBProxyName:                 name,
		DBProxyARN:                  arn.Build("rds", b.region, b.accountID, fmt.Sprintf("db-proxy:prx-%s", name)),
		Status:                      instanceStatusAvailable,
		Endpoint:                    fmt.Sprintf("%s.proxy-%s.%s.rds.amazonaws.com", name, proxyRandSuffix(), b.region),
		EngineFamily:                engineFamily,
		RoleARN:                     roleARN,
		Auth:                        auth,
		VpcSubnetIDs:                vpcSubnetIDs,
		VpcSecurityGroupIDs:         vpcSecurityGroupIDs,
		IdleClientTimeout:           proxyDefaultIdleClientTimeout,
		CreatedDate:                 time.Now(),
		UpdatedDate:                 time.Now(),
		DefaultAuthScheme:           defaultAuthScheme,
		EndpointNetworkType:         endpointNetworkType,
		TargetConnectionNetworkType: targetConnectionNetworkType,
		ConnectionPoolConfig: ConnectionPoolConfig{
			MaxConnectionsPercent:     proxyDefaultMaxConnectionsPct,
			MaxIdleConnectionsPercent: proxyDefaultMaxIdleConnectionsPct,
			ConnectionBorrowTimeout:   proxyDefaultBorrowTimeout,
		},
	}

	b.proxies.Put(proxy)

	// Auto-create default target group
	tg := &DBProxyTargetGroup{
		OwnerAccountID:       b.caller,
		DBProxyName:          name,
		TargetGroupName:      proxyDefaultTargetGroupName,
		TargetGroupARN:       arn.Build("rds", b.region, b.accountID, fmt.Sprintf("target-group:%s/default", name)),
		IsDefault:            true,
		Status:               instanceStatusAvailable,
		CreatedDate:          time.Now(),
		UpdatedDate:          time.Now(),
		ConnectionPoolConfig: proxy.ConnectionPoolConfig,
	}
	b.proxyTargetGroups.Put(tg)

	return proxy, nil
}

// DeleteDBProxy deletes a DB proxy.
func (b *InMemoryBackend) DeleteDBProxy(name string) (*DBProxy, error) {
	b.mu.Lock("DeleteDBProxy")
	defer b.mu.Unlock()

	proxy, exists := viewOf(b.caller, b.proxies).Get(name)
	if !exists {
		return nil, fmt.Errorf("%w: DBProxy %s not found", ErrDBProxyNotFound, name)
	}

	b.proxies.Delete(name)

	// Clean up associated target groups and targets
	for _, tg := range viewOf(b.caller, b.proxyTargetGroups).All() {
		if tg.DBProxyName == name {
			b.proxyTargetGroups.Delete(proxyTargetGroupsKeyFn(tg))
		}
	}
	delete(b.proxyTargets, name)
	for _, ep := range viewOf(b.caller, b.proxyEndpoints).All() {
		if ep.DBProxyName == name {
			b.proxyEndpoints.Delete(proxyEndpointsKeyFn(ep))
		}
	}

	return proxy, nil
}

// DescribeDBProxies returns DB proxies, optionally filtered by name.
func (b *InMemoryBackend) DescribeDBProxies(name string) ([]DBProxy, error) {
	b.mu.RLock("DescribeDBProxies")
	defer b.mu.RUnlock()

	result := make([]DBProxy, 0, b.proxies.Len())
	for _, p := range viewOf(b.caller, b.proxies).All() {
		if name != "" && p.DBProxyName != name {
			continue
		}
		result = append(result, *p)
	}

	if name != "" && len(result) == 0 {
		return nil, fmt.Errorf("%w: DBProxy %s not found", ErrDBProxyNotFound, name)
	}

	return result, nil
}

// ModifyDBProxy modifies a DB proxy's settings.
func (b *InMemoryBackend) ModifyDBProxy(
	name string,
	requireTLS *bool,
	idleClientTimeout *int,
	auth []UserAuthConfig,
	defaultAuthScheme string,
) (*DBProxy, error) {
	b.mu.Lock("ModifyDBProxy")
	defer b.mu.Unlock()

	proxy, exists := viewOf(b.caller, b.proxies).Get(name)
	if !exists {
		return nil, fmt.Errorf("%w: DBProxy %s not found", ErrDBProxyNotFound, name)
	}

	if requireTLS != nil {
		proxy.RequireTLS = *requireTLS
	}
	if idleClientTimeout != nil {
		proxy.IdleClientTimeout = *idleClientTimeout
	}
	if len(auth) > 0 {
		proxy.Auth = auth
	}
	if defaultAuthScheme != "" {
		proxy.DefaultAuthScheme = defaultAuthScheme
	}
	proxy.UpdatedDate = time.Now()
	cp := *proxy

	return &cp, nil
}

// RegisterDBProxyTargets registers DB instances or clusters as targets for a proxy.
func (b *InMemoryBackend) RegisterDBProxyTargets(
	proxyName, _ string,
	dbInstanceIDs, dbClusterIDs []string,
) ([]DBProxyTarget, error) {
	b.mu.Lock("RegisterDBProxyTargets")
	defer b.mu.Unlock()

	if _, exists := viewOf(b.caller, b.proxies).Get(proxyName); !exists {
		return nil, fmt.Errorf("%w: DBProxy %s not found", ErrDBProxyNotFound, proxyName)
	}

	if b.proxyTargets[proxyName] == nil {
		b.proxyTargets[proxyName] = make([]DBProxyTarget, 0)
	}

	targets := make([]DBProxyTarget, 0, len(dbInstanceIDs)+len(dbClusterIDs))

	for _, id := range dbInstanceIDs {
		target := DBProxyTarget{
			TargetARN:     arn.Build("rds", b.region, b.accountID, fmt.Sprintf("db:%s", id)),
			Endpoint:      fmt.Sprintf("%s.%s.rds.amazonaws.com", id, b.region),
			RdsResourceID: id,
			Port:          proxyDefaultPort,
			Type:          "RDS_INSTANCE",
			Role:          clusterEndpointReadWrite,
			TargetHealth:  "AVAILABLE",
		}
		targets = append(targets, target)
		b.proxyTargets[proxyName] = append(b.proxyTargets[proxyName], target)
	}

	for _, id := range dbClusterIDs {
		target := DBProxyTarget{
			TargetARN:        arn.Build("rds", b.region, b.accountID, fmt.Sprintf("cluster:%s", id)),
			Endpoint:         fmt.Sprintf("%s.cluster-%s.%s.rds.amazonaws.com", id, b.accountID[:8], b.region),
			TrackedClusterID: id,
			RdsResourceID:    id,
			Port:             proxyDefaultPort,
			Type:             "TRACKED_CLUSTER",
			Role:             clusterEndpointReadWrite,
			TargetHealth:     "AVAILABLE",
		}
		targets = append(targets, target)
		b.proxyTargets[proxyName] = append(b.proxyTargets[proxyName], target)
	}

	return targets, nil
}

// DeregisterDBProxyTargets removes targets from a DB proxy.
func (b *InMemoryBackend) DeregisterDBProxyTargets(
	proxyName, _ string,
	dbInstanceIDs, dbClusterIDs []string,
) error {
	b.mu.Lock("DeregisterDBProxyTargets")
	defer b.mu.Unlock()

	if _, exists := viewOf(b.caller, b.proxies).Get(proxyName); !exists {
		return fmt.Errorf("%w: DBProxy %s not found", ErrDBProxyNotFound, proxyName)
	}

	removeIDs := make(map[string]bool)
	for _, id := range dbInstanceIDs {
		removeIDs[id] = true
	}
	for _, id := range dbClusterIDs {
		removeIDs[id] = true
	}

	existing := b.proxyTargets[proxyName]
	updated := make([]DBProxyTarget, 0, len(existing))
	for _, t := range existing {
		if !removeIDs[t.RdsResourceID] {
			updated = append(updated, t)
		}
	}
	b.proxyTargets[proxyName] = updated

	return nil
}

// DescribeDBProxyTargets returns the targets for a DB proxy.
func (b *InMemoryBackend) DescribeDBProxyTargets(proxyName, _ string) ([]DBProxyTarget, error) {
	b.mu.RLock("DescribeDBProxyTargets")
	defer b.mu.RUnlock()

	if _, exists := viewOf(b.caller, b.proxies).Get(proxyName); !exists {
		return nil, fmt.Errorf("%w: DBProxy %s not found", ErrDBProxyNotFound, proxyName)
	}

	targets := b.proxyTargets[proxyName]
	if targets == nil {
		return []DBProxyTarget{}, nil
	}

	return targets, nil
}

// DescribeDBProxyTargetGroups returns target groups for a DB proxy.
func (b *InMemoryBackend) DescribeDBProxyTargetGroups(proxyName, targetGroupName string) ([]DBProxyTargetGroup, error) {
	b.mu.RLock("DescribeDBProxyTargetGroups")
	defer b.mu.RUnlock()

	if _, exists := viewOf(b.caller, b.proxies).Get(proxyName); !exists {
		return nil, fmt.Errorf("%w: DBProxy %s not found", ErrDBProxyNotFound, proxyName)
	}

	result := make([]DBProxyTargetGroup, 0, b.proxyTargetGroups.Len())
	for _, tg := range viewOf(b.caller, b.proxyTargetGroups).All() {
		if tg.DBProxyName != proxyName {
			continue
		}
		if targetGroupName != "" && tg.TargetGroupName != targetGroupName {
			continue
		}
		result = append(result, *tg)
	}

	return result, nil
}

// ModifyDBProxyTargetGroup modifies the connection pool settings for a proxy target group.
func (b *InMemoryBackend) ModifyDBProxyTargetGroup(
	proxyName, targetGroupName, newName string,
	cfg ConnectionPoolConfig,
) (*DBProxyTargetGroup, error) {
	if err := validateTargetGroupNewName(newName); err != nil {
		return nil, err
	}
	b.mu.Lock("ModifyDBProxyTargetGroup")
	defer b.mu.Unlock()

	key := proxyName + "/" + targetGroupName
	tg, exists := viewOf(b.caller, b.proxyTargetGroups).Get(key)
	if !exists {
		return nil, fmt.Errorf(
			"%w: target group %s for proxy %s not found",
			ErrDBProxyTargetGroupNotFound,
			targetGroupName,
			proxyName,
		)
	}

	if newName != "" && newName != tg.TargetGroupName {
		if err := b.renameTargetGroupLocked(tg, newName); err != nil {
			return nil, err
		}
	}

	tg.ConnectionPoolConfig = cfg
	tg.UpdatedDate = time.Now()
	cp := *tg

	return &cp, nil
}

// renameTargetGroupLocked renames tg; the SDK doc for NewName states "You can't rename the default target group".
func (b *InMemoryBackend) renameTargetGroupLocked(tg *DBProxyTargetGroup, newName string) error {
	if tg.TargetGroupName == proxyDefaultTargetGroupName {
		return fmt.Errorf("%w: you can't rename the default target group", ErrInvalidParameter)
	}
	if _, taken := b.proxyTargetGroups.Get(tg.DBProxyName + "/" + newName); taken {
		return fmt.Errorf("%w: target group %s already exists", ErrInvalidParameter, newName)
	}
	b.proxyTargetGroups.Delete(proxyTargetGroupsKeyFn(tg))
	tg.TargetGroupName = newName
	b.proxyTargetGroups.Put(tg)

	return nil
}

// validateTargetGroupNewName enforces the NewName identifier rules (api_op_ModifyDBProxyTargetGroup.go:44).
func validateTargetGroupNewName(newName string) error {
	if newName == "" {
		return nil
	}
	if !dbInstanceIDRegex.MatchString(newName) || strings.HasSuffix(newName, "-") || strings.Contains(newName, "--") {
		return fmt.Errorf("%w: NewName %q is not a valid identifier", ErrInvalidParameter, newName)
	}

	return nil
}

// CreateDBProxyEndpoint creates a custom endpoint for a DB proxy.
func (b *InMemoryBackend) CreateDBProxyEndpoint(
	proxyName, endpointName, targetRole string,
	vpcSubnetIDs, vpcSGIDs []string,
	endpointNetworkType string,
) (*DBProxyEndpoint, error) {
	b.mu.Lock("CreateDBProxyEndpoint")
	defer b.mu.Unlock()

	if _, exists := viewOf(b.caller, b.proxies).Get(proxyName); !exists {
		return nil, fmt.Errorf("%w: DBProxy %s not found", ErrDBProxyNotFound, proxyName)
	}
	if _, exists := b.proxyEndpoints.Get(endpointName); exists {
		return nil, fmt.Errorf("%w: %s", ErrDBProxyEndpointAlreadyExists, endpointName)
	}

	if targetRole == "" {
		targetRole = clusterEndpointReadWrite
	}

	ep := &DBProxyEndpoint{
		OwnerAccountID:      b.caller,
		DBProxyEndpointName: endpointName,
		DBProxyEndpointARN:  arn.Build("rds", b.region, b.accountID, fmt.Sprintf("db-proxy-endpoint:%s", endpointName)),
		DBProxyName:         proxyName,
		Status:              instanceStatusAvailable,
		Endpoint: fmt.Sprintf(
			"%s.endpoint.proxy-%s.%s.rds.amazonaws.com",
			endpointName, proxyRandSuffix(), b.region,
		),
		TargetRole:          targetRole,
		VpcSubnetIDs:        vpcSubnetIDs,
		VpcSecurityGroupIDs: vpcSGIDs,
		IsDefault:           false,
		CreatedDate:         time.Now(),
		EndpointNetworkType: endpointNetworkType,
	}

	b.proxyEndpoints.Put(ep)

	return ep, nil
}

// DeleteDBProxyEndpoint deletes a custom proxy endpoint.
func (b *InMemoryBackend) DeleteDBProxyEndpoint(endpointName string) (*DBProxyEndpoint, error) {
	b.mu.Lock("DeleteDBProxyEndpoint")
	defer b.mu.Unlock()

	ep, exists := viewOf(b.caller, b.proxyEndpoints).Get(endpointName)
	if !exists {
		return nil, fmt.Errorf("%w: DBProxyEndpoint %s not found", ErrDBProxyEndpointNotFound, endpointName)
	}
	if ep.IsDefault {
		return nil, ErrCannotDeleteDefaultProxyEndpoint
	}
	b.proxyEndpoints.Delete(endpointName)

	return ep, nil
}

// DescribeDBProxyEndpoints returns proxy endpoints, optionally filtered.
func (b *InMemoryBackend) DescribeDBProxyEndpoints(proxyName, endpointName string) ([]DBProxyEndpoint, error) {
	b.mu.RLock("DescribeDBProxyEndpoints")
	defer b.mu.RUnlock()

	result := make([]DBProxyEndpoint, 0, b.proxyEndpoints.Len())
	for _, ep := range viewOf(b.caller, b.proxyEndpoints).All() {
		if proxyName != "" && ep.DBProxyName != proxyName {
			continue
		}
		if endpointName != "" && ep.DBProxyEndpointName != endpointName {
			continue
		}
		result = append(result, *ep)
	}

	if endpointName != "" && len(result) == 0 {
		return nil, fmt.Errorf("%w: DBProxyEndpoint %s not found", ErrDBProxyEndpointNotFound, endpointName)
	}

	return result, nil
}

// ModifyDBProxyEndpoint modifies a proxy endpoint's settings.
func (b *InMemoryBackend) ModifyDBProxyEndpoint(endpointName string, vpcSGIDs []string) (*DBProxyEndpoint, error) {
	b.mu.Lock("ModifyDBProxyEndpoint")
	defer b.mu.Unlock()

	ep, exists := viewOf(b.caller, b.proxyEndpoints).Get(endpointName)
	if !exists {
		return nil, fmt.Errorf("%w: DBProxyEndpoint %s not found", ErrDBProxyEndpointNotFound, endpointName)
	}
	if len(vpcSGIDs) > 0 {
		ep.VpcSecurityGroupIDs = vpcSGIDs
	}

	return ep, nil
}

const proxyRandSuffixBytes = 4

const (
	proxyDefaultTargetGroupName       = "default"
	proxyDefaultIdleClientTimeout     = 1800
	proxyDefaultMaxConnectionsPct     = 100
	proxyDefaultMaxIdleConnectionsPct = 50
	proxyDefaultBorrowTimeout         = 120
	proxyDefaultPort                  = 3306
)
