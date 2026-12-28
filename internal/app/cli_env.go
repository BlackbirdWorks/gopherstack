package app

import "github.com/blackbirdworks/gopherstack/internal/wiring/common"

var _ common.Env = (*CLI)(nil)

func (c *CLI) GetPort() string             { return c.Port }
func (c *CLI) GetLambdaDockerHost() string { return c.Lambda.DockerHost }
func (c *CLI) GetSigV4Secret() string      { return c.SigV4Secret }
func (c *CLI) GetValidateSigV4() bool      { return c.ValidateSigV4 }
func (c *CLI) GetEnforceIAM() bool         { return c.EnforceIAM }
func (c *CLI) GetEnforceSecurityGroups() bool {
	return c.EnforceSecurityGroups
}
func (c *CLI) GetEnforceServiceQuotas() bool { return c.EnforceServiceQuotas }
func (c *CLI) GetCostResourceLevelData() bool {
	return c.CostResourceLevelData
}
func (c *CLI) GetDNSListenAddr() string { return c.DNSListenAddr }
func (c *CLI) GetDNSResolveIP() string  { return c.DNSResolveIP }
