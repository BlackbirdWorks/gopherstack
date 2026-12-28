package compute

import "github.com/blackbirdworks/gopherstack/pkgs/service"

// WireAutoScalingAndECSTargets wires Auto Scaling and ECS to EC2, classic ELB, ELBv2 and Cloud Map.
func WireAutoScalingAndECSTargets(byName map[string]service.Registerable) {
	// Wire Auto Scaling → EC2 so scale-out launches real (mock) EC2 instances
	// and scale-in terminates them there too, instead of Auto Scaling
	// fabricating instance IDs with no EC2-side record.
	wireAutoScalingEC2(byName["Autoscaling"], byName["EC2"])

	// Wire Auto Scaling → ELBv2 so TargetGroupARNs membership changes
	// register/deregister real ELBv2 targets, instead of TargetGroupARNs
	// being stored and echoed with no effect on DescribeTargetHealth.
	wireAutoScalingELBv2(byName["Autoscaling"], byName["ELBv2"])

	// Wire Auto Scaling → classic ELB so LoadBalancerNames membership changes
	// register/deregister real ELB instances, instead of LoadBalancerNames
	// being stored and echoed with no effect on DescribeInstanceHealth.
	wireAutoScalingELB(byName["Autoscaling"], byName["ELB"])

	// Wire ECS → ELBv2 so tasks belonging to a service with LoadBalancers
	// configured register/deregister as real ELBv2 targets as they
	// reach/leave RUNNING, instead of Service.LoadBalancers being stored and
	// echoed with no effect on DescribeTargetHealth.
	wireECSELBv2(byName["ECS"], byName["ELBv2"])
	wireECSCloudMap(byName)
}

// WireECSScaling wires ECS capacity-provider scaling and deployment hooks.
func WireECSScaling(byName map[string]service.Registerable) {
	wireECSAutoScaling(byName)
	wireECSDeploymentHooks(byName)
}

// WireEKSIdentity wires EKS IRSA, token authentication and Pod Identity to STS.
func WireEKSIdentity(byName map[string]service.Registerable) {
	wireEKSIRSAToSTS(byName["EKS"], byName["STS"])
	wireEKSTokenAuth(byName)
	wireEKSPodIdentity(byName)
}
