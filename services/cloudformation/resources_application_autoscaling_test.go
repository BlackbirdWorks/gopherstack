package cloudformation_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	appautoscalingbackend "github.com/blackbirdworks/gopherstack/services/applicationautoscaling"
	"github.com/blackbirdworks/gopherstack/services/cloudformation"
)

// int32p is a test helper for applicationautoscaling.RegisterScalableTarget's
// *int32 MinCapacity/MaxCapacity parameters.
func int32p(v int32) *int32 { return new(v) }

// TestResourceCreator_AppAutoScaling_ScalableTarget_CreateDelete verifies
// scalable target is registered in the backend and deregistered on delete.
func TestResourceCreator_AppAutoScaling_ScalableTarget_CreateDelete(t *testing.T) {
	t.Parallel()

	backends := newExtraServiceBackends(t)
	rc := cloudformation.NewResourceCreator(backends)

	props := map[string]any{
		"ServiceNamespace":  "ecs",
		"ResourceId":        "service/my-cluster/my-service",
		"ScalableDimension": "ecs:service:DesiredCount",
		"MinCapacity":       float64(2),
		"MaxCapacity":       float64(20),
	}

	physID, err := rc.Create(t.Context(), "MyTarget", "AWS::ApplicationAutoScaling::ScalableTarget", props, nil, nil)
	require.NoError(t, err)
	assert.NotEmpty(t, physID)
	assert.Equal(t, "service/my-cluster/my-service|ecs:service:DesiredCount|ecs", physID)

	// Verify it is registered in the backend.
	targets, _, _ := backends.AppAutoScaling.Backend.DescribeScalableTargets(
		appautoscalingbackend.DescribeScalableTargetsFilter{},
	)
	assert.Len(t, targets, 1)
	assert.Equal(t, "service/my-cluster/my-service", targets[0].ResourceID)

	err = rc.Delete(t.Context(), "AWS::ApplicationAutoScaling::ScalableTarget", physID, nil, nil)
	require.NoError(t, err)

	// Verify it is deregistered.
	targets, _, _ = backends.AppAutoScaling.Backend.DescribeScalableTargets(
		appautoscalingbackend.DescribeScalableTargetsFilter{},
	)
	assert.Empty(t, targets)
}

func TestResourceCreator_AppAutoScaling_ScalableTarget_DeleteLegacyARN(t *testing.T) {
	t.Parallel()

	backends := newExtraServiceBackends(t)
	rc := cloudformation.NewResourceCreator(backends)

	minCap, maxCap := int32(1), int32(5)
	target, err := backends.AppAutoScaling.Backend.RegisterScalableTarget(
		"ecs", "service/c/s", "ecs:service:DesiredCount", &minCap, &maxCap, nil, "", nil,
	)
	require.NoError(t, err)

	require.NoError(t, rc.Delete(t.Context(), "AWS::ApplicationAutoScaling::ScalableTarget", target.ARN, nil, nil))

	targets, _, _ := backends.AppAutoScaling.Backend.DescribeScalableTargets(
		appautoscalingbackend.DescribeScalableTargetsFilter{},
	)
	assert.Empty(t, targets)
}

// TestResourceCreator_AppAutoScaling_ScalingPolicy_CreateDelete verifies
// scaling policy is created and deleted correctly.
func TestResourceCreator_AppAutoScaling_ScalingPolicy_CreateDelete(t *testing.T) {
	t.Parallel()

	backends := newExtraServiceBackends(t)
	rc := cloudformation.NewResourceCreator(backends)

	props := map[string]any{
		"PolicyName":        "cfn-test-policy",
		"ServiceNamespace":  "ecs",
		"ResourceId":        "service/default/svc",
		"ScalableDimension": "ecs:service:DesiredCount",
		"PolicyType":        "TargetTrackingScaling",
	}

	// Real CloudFormation requires the ScalableTarget to exist first (it is a
	// separate AWS::ApplicationAutoScaling::ScalableTarget resource); register it
	// so PutScalingPolicy does not fail with ObjectNotFoundException.
	_, regErr := backends.AppAutoScaling.Backend.RegisterScalableTarget(
		"ecs", "service/default/svc", "ecs:service:DesiredCount", int32p(1), int32p(10), nil, "", nil,
	)
	require.NoError(t, regErr)

	physID, err := rc.Create(t.Context(), "MyPolicy", "AWS::ApplicationAutoScaling::ScalingPolicy", props, nil, nil)
	require.NoError(t, err)
	assert.NotEmpty(t, physID)

	policies, _, _ := backends.AppAutoScaling.Backend.DescribeScalingPolicies(
		appautoscalingbackend.DescribeScalingPoliciesFilter{},
	)
	assert.Len(t, policies, 1)
	assert.Equal(t, "cfn-test-policy", policies[0].PolicyName)

	err = rc.Delete(t.Context(), "AWS::ApplicationAutoScaling::ScalingPolicy", physID, nil, nil)
	require.NoError(t, err)

	policies, _, _ = backends.AppAutoScaling.Backend.DescribeScalingPolicies(
		appautoscalingbackend.DescribeScalingPoliciesFilter{},
	)
	assert.Empty(t, policies)
}

func TestResourceCreator_AppAutoScaling_DeleteAcrossPages(t *testing.T) {
	t.Parallel()

	const count = 60

	backends := newExtraServiceBackends(t)
	rc := cloudformation.NewResourceCreator(backends)

	policyIDs := make([]string, 0, count)
	targetARNs := make([]string, 0, count)

	for i := range count {
		resourceID := fmt.Sprintf("service/default/svc-%02d", i)

		target, err := backends.AppAutoScaling.Backend.RegisterScalableTarget(
			"ecs", resourceID, "ecs:service:DesiredCount", int32p(1), int32p(10), nil, "", nil,
		)
		require.NoError(t, err)

		targetARNs = append(targetARNs, target.ARN)

		policyID, err := rc.Create(t.Context(), "P", "AWS::ApplicationAutoScaling::ScalingPolicy", map[string]any{
			"PolicyName": "p", "ServiceNamespace": "ecs", "ResourceId": resourceID,
			"ScalableDimension": "ecs:service:DesiredCount", "PolicyType": "TargetTrackingScaling",
		}, nil, nil)
		require.NoError(t, err)

		policyIDs = append(policyIDs, policyID)
	}

	slices.SortFunc(policyIDs, func(a, b string) int { return strings.Compare(b, a) })
	slices.SortFunc(targetARNs, func(a, b string) int { return strings.Compare(b, a) })

	for _, id := range policyIDs {
		require.NoError(t, rc.Delete(t.Context(), "AWS::ApplicationAutoScaling::ScalingPolicy", id, nil, nil))
	}

	for _, arn := range targetARNs {
		require.NoError(t, rc.Delete(t.Context(), "AWS::ApplicationAutoScaling::ScalableTarget", arn, nil, nil))
	}

	policies, _, _ := backends.AppAutoScaling.Backend.DescribeScalingPolicies(
		appautoscalingbackend.DescribeScalingPoliciesFilter{},
	)
	assert.Empty(t, policies)

	targets, _, _ := backends.AppAutoScaling.Backend.DescribeScalableTargets(
		appautoscalingbackend.DescribeScalableTargetsFilter{},
	)
	assert.Empty(t, targets)
}

func TestResourceCreator_AppAutoScaling_ResourceIDWithPipe(t *testing.T) {
	t.Parallel()

	backends := newExtraServiceBackends(t)
	rc := cloudformation.NewResourceCreator(backends)

	const (
		resourceID = "https://example.com/a|b"
		dimension  = "custom-resource:ResourceType:Property"
	)

	physID, err := rc.Create(t.Context(), "T", "AWS::ApplicationAutoScaling::ScalableTarget", map[string]any{
		"ServiceNamespace": "custom-resource", "ResourceId": resourceID, "ScalableDimension": dimension,
		"MinCapacity": float64(1), "MaxCapacity": float64(2),
	}, nil, nil)
	require.NoError(t, err)
	assert.Equal(t, resourceID+"|"+dimension+"|custom-resource", physID)

	_, err = rc.Create(t.Context(), "P", "AWS::ApplicationAutoScaling::ScalingPolicy", map[string]any{
		"PolicyName": "p", "ScalingTargetId": physID, "PolicyType": "TargetTrackingScaling",
	}, nil, nil)
	require.NoError(t, err)

	policies, _, _ := backends.AppAutoScaling.Backend.DescribeScalingPolicies(
		appautoscalingbackend.DescribeScalingPoliciesFilter{ServiceNamespace: "custom-resource"},
	)
	require.Len(t, policies, 1)
	assert.Equal(t, resourceID, policies[0].ResourceID)
	assert.Equal(t, dimension, policies[0].ScalableDimension)

	require.NoError(t, rc.Delete(t.Context(), "AWS::ApplicationAutoScaling::ScalableTarget", physID, nil, nil))

	targets, _, _ := backends.AppAutoScaling.Backend.DescribeScalableTargets(
		appautoscalingbackend.DescribeScalableTargetsFilter{},
	)
	assert.Empty(t, targets)
}
