package common

// Env is what cross-service wiring code reads from the application config.
// It holds scalars only so this package stays free of services/* imports;
// domain packages declare their own small interfaces for service types.
type Env interface {
	GetPort() string
	GetLambdaDockerHost() string
	GetSigV4Secret() string
	GetValidateSigV4() bool
	GetEnforceIAM() bool
	GetEnforceSecurityGroups() bool
	GetEnforceServiceQuotas() bool
	GetCostResourceLevelData() bool
	GetEC2ComputeProvider() string
	GetDNSListenAddr() string
	GetDNSResolveIP() string
}
