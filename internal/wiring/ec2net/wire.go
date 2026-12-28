package ec2net

import "github.com/blackbirdworks/gopherstack/pkgs/service"

// WireInspector2AMI resolves Inspector2 on-demand scan AMIs from EC2.
func WireInspector2AMI(byName map[string]service.Registerable) {
	wireInspector2AMIResolver(byName["Inspector2"], byName["EC2"])
}

// WireGatewayResolvers validates Direct Connect and Network Manager references against EC2 and each other.
func WireGatewayResolvers(byName map[string]service.Registerable) {
	wireDirectConnectEC2(byName["DirectConnect"], byName["EC2"])
	wireNetworkManager(byName)
}

// WireLoadBalancersAndEFS validates ELB, ELBv2 and EFS network references against EC2, ACM and IAM.
func WireLoadBalancersAndEFS(byName map[string]service.Registerable) {
	wireELBCrossService(byName["ELB"], byName["EC2"], byName["ACM"], byName["IAM"])
	wireELBv2CrossService(byName["ELBv2"], byName["EC2"], byName["ACM"], byName["IAM"])
	wireEFSCrossService(byName["EFS"], byName["EC2"])
}

// WireVPCLatticeEndpoints feeds EC2 VPC endpoints into VPC Lattice endpoint association lists.
func WireVPCLatticeEndpoints(byName map[string]service.Registerable) {
	wireVPCLatticeEndpoints(byName["VPCLattice"], byName["EC2"])
}

func wireNetworkManager(byName map[string]service.Registerable) {
	wireNetworkManagerEC2(byName["NetworkManager"], byName["EC2"])
	wireNetworkManagerDirectConnect(byName["NetworkManager"], byName["DirectConnect"])
}
