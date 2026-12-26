package cloudformation

import (
	"fmt"
	"strings"

	appautoscalingbackend "github.com/blackbirdworks/gopherstack/services/applicationautoscaling"
)

func (rc *ResourceCreator) createAppAutoScalingResource(
	logicalID, resourceType string,
	props map[string]any,
	params, physicalIDs map[string]string,
) (string, bool, error) {
	switch resourceType {
	case "AWS::ApplicationAutoScaling::ScalableTarget":
		id, err := rc.createAppAutoScalingScalableTarget(logicalID, props, params, physicalIDs)

		return id, true, err
	case "AWS::ApplicationAutoScaling::ScalingPolicy":
		id, err := rc.createAppAutoScalingScalingPolicy(logicalID, props, params, physicalIDs)

		return id, true, err
	default:
		return "", false, nil
	}
}

func (rc *ResourceCreator) createAppAutoScalingScalableTarget(
	logicalID string,
	props map[string]any,
	params, physicalIDs map[string]string,
) (string, error) {
	if rc.backends.AppAutoScaling == nil {
		return logicalID + "-stub", nil
	}

	serviceNamespace := strProp(props, "ServiceNamespace", params, physicalIDs)
	resourceID := strProp(props, "ResourceId", params, physicalIDs)
	scalableDimension := strProp(props, "ScalableDimension", params, physicalIDs)

	if serviceNamespace == "" {
		serviceNamespace = "ecs"
	}
	if resourceID == "" {
		resourceID = "service/" + logicalID + "/default"
	}
	if scalableDimension == "" {
		scalableDimension = "ecs:service:DesiredCount"
	}

	var minCap, maxCap int32 = 1, 10
	if v, ok := props["MinCapacity"].(float64); ok {
		minCap = floatToInt32(v)
	}
	if v, ok := props["MaxCapacity"].(float64); ok {
		maxCap = floatToInt32(v)
	}

	roleARN := strProp(props, "RoleARN", params, physicalIDs)

	_, err := rc.backends.AppAutoScaling.Backend.RegisterScalableTarget(
		serviceNamespace, resourceID, scalableDimension, &minCap, &maxCap, nil, roleARN, nil,
	)
	if err != nil {
		return "", fmt.Errorf("register scalable target %s: %w", resourceID, err)
	}

	return scalingTargetID(serviceNamespace, resourceID, scalableDimension), nil
}

// scalingTargetID is the Ref value of a ScalableTarget: <ResourceId>|<ScalableDimension>|<ServiceNamespace>.
func scalingTargetID(serviceNamespace, resourceID, scalableDimension string) string {
	return resourceID + "|" + scalableDimension + "|" + serviceNamespace
}

// parseScalingTargetID splits a ScalableTarget Ref from the right, since a ResourceId may itself contain "|".
func parseScalingTargetID(id string) (string, string, string, bool) {
	rest, serviceNamespace, ok := strings.CutLast(id, "|")
	if !ok {
		return "", "", "", false
	}

	resourceID, scalableDimension, ok := strings.CutLast(rest, "|")
	if !ok || resourceID == "" || scalableDimension == "" || serviceNamespace == "" {
		return "", "", "", false
	}

	return serviceNamespace, resourceID, scalableDimension, true
}

func (rc *ResourceCreator) deleteAppAutoScalingScalableTarget(physicalID string) error {
	if rc.backends.AppAutoScaling == nil {
		return nil
	}

	if ns, resourceID, dimension, ok := parseScalingTargetID(physicalID); ok {
		return rc.backends.AppAutoScaling.Backend.DeregisterScalableTarget(ns, resourceID, dimension)
	}

	// Stacks persisted before the Ref change carry the target ARN.
	filter := appautoscalingbackend.DescribeScalableTargetsFilter{}

	for {
		targets, next, err := rc.backends.AppAutoScaling.Backend.DescribeScalableTargets(filter)
		if err != nil {
			return fmt.Errorf("describe scalable targets: %w", err)
		}

		for _, t := range targets {
			if t.ARN == physicalID {
				return rc.backends.AppAutoScaling.Backend.DeregisterScalableTarget(
					t.ServiceNamespace, t.ResourceID, t.ScalableDimension,
				)
			}
		}

		if next == "" {
			return nil
		}

		filter.NextToken = next
	}
}

func (rc *ResourceCreator) createAppAutoScalingScalingPolicy(
	logicalID string,
	props map[string]any,
	params, physicalIDs map[string]string,
) (string, error) {
	if rc.backends.AppAutoScaling == nil {
		return logicalID + "-stub", nil
	}

	policyName := strProp(props, "PolicyName", params, physicalIDs)
	if policyName == "" {
		policyName = logicalID
	}

	serviceNamespace := strProp(props, "ServiceNamespace", params, physicalIDs)
	resourceID := strProp(props, "ResourceId", params, physicalIDs)
	scalableDimension := strProp(props, "ScalableDimension", params, physicalIDs)
	policyType := strProp(props, "PolicyType", params, physicalIDs)

	if ns, rid, dim, ok := parseScalingTargetID(strProp(props, "ScalingTargetId", params, physicalIDs)); ok {
		serviceNamespace, resourceID, scalableDimension = ns, rid, dim
	}

	if serviceNamespace == "" {
		serviceNamespace = "ecs"
	}
	if resourceID == "" {
		resourceID = "service/" + logicalID + "/default"
	}
	if scalableDimension == "" {
		scalableDimension = "ecs:service:DesiredCount"
	}

	policy, err := rc.backends.AppAutoScaling.Backend.PutScalingPolicy(
		serviceNamespace, resourceID, scalableDimension, policyName, policyType, nil, nil, nil,
	)
	if err != nil {
		return "", fmt.Errorf("put scaling policy %s: %w", policyName, err)
	}

	return policy.ARN, nil
}

func (rc *ResourceCreator) deleteAppAutoScalingScalingPolicy(policyARN string) error {
	if rc.backends.AppAutoScaling == nil {
		return nil
	}

	filter := appautoscalingbackend.DescribeScalingPoliciesFilter{}

	for {
		policies, next, err := rc.backends.AppAutoScaling.Backend.DescribeScalingPolicies(filter)
		if err != nil {
			return fmt.Errorf("describe scaling policies: %w", err)
		}

		for _, p := range policies {
			if p.ARN == policyARN {
				return rc.backends.AppAutoScaling.Backend.DeleteScalingPolicy(
					p.ServiceNamespace, p.ResourceID, p.ScalableDimension, p.PolicyName,
				)
			}
		}

		if next == "" {
			return nil
		}

		filter.NextToken = next
	}
}

// deleteAppAutoScalingResource handles deletion for Application Auto Scaling resource types.
func (rc *ResourceCreator) deleteAppAutoScalingResource(resourceType, physicalID string) (bool, error) {
	switch resourceType {
	case "AWS::ApplicationAutoScaling::ScalableTarget":
		return true, rc.deleteAppAutoScalingScalableTarget(physicalID)
	case "AWS::ApplicationAutoScaling::ScalingPolicy":
		return true, rc.deleteAppAutoScalingScalingPolicy(physicalID)
	}

	return false, nil
}
