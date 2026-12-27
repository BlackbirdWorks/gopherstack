package app

import (
	"context"
	"fmt"

	"github.com/blackbirdworks/gopherstack/internal/wiring/common"
	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	"github.com/blackbirdworks/gopherstack/pkgs/regionpeers"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	autoscalingbackend "github.com/blackbirdworks/gopherstack/services/autoscaling"
	cwbackend "github.com/blackbirdworks/gopherstack/services/cloudwatch"
	ec2backend "github.com/blackbirdworks/gopherstack/services/ec2"
	ecsbackend "github.com/blackbirdworks/gopherstack/services/ecs"
	elbbackend "github.com/blackbirdworks/gopherstack/services/elb"
	elbv2backend "github.com/blackbirdworks/gopherstack/services/elbv2"
	fisbackend "github.com/blackbirdworks/gopherstack/services/fis"
	lambdabackend "github.com/blackbirdworks/gopherstack/services/lambda"
	snsbackend "github.com/blackbirdworks/gopherstack/services/sns"
)

// wireCloudWatchAlarmActions connects the CloudWatch backend to SNS and Lambda so that
// alarm state transitions trigger action notifications.
func wireCloudWatchAlarmActions(cwReg, snsReg, lambdaReg service.Registerable) {
	cwH, ok1 := cwReg.(*cwbackend.Handler)
	snsH, ok2 := snsReg.(*snsbackend.Handler)
	lambdaH, ok3 := lambdaReg.(*lambdabackend.Handler)

	if !ok1 {
		return
	}

	cwBk, ok4 := cwH.Backend.(*cwbackend.InMemoryBackend)
	if !ok4 {
		return
	}

	if ok2 {
		if snsBk, isSNS := snsH.Backend.(*snsbackend.InMemoryBackend); isSNS {
			cwBk.SetSNSPublisher(&cwSNSPublisherAdapter{backend: snsBk})
		}
	}

	if ok3 {
		if lambdaBk, isLambda := lambdaH.Backend.(*lambdabackend.InMemoryBackend); isLambda {
			cwBk.SetLambdaInvoker(&cwLambdaInvokerAdapter{backend: lambdaBk})
		}
	}
}

// wireCloudWatchInfraActions connects the CloudWatch backend to the EC2 and Auto
// Scaling backends so that arn:aws:automate EC2 alarm actions and scaling-policy
// alarm actions actually mutate instance state / trigger scaling.
func wireCloudWatchInfraActions(cwReg, ec2Reg, asgReg service.Registerable) {
	cwH, ok := cwReg.(*cwbackend.Handler)
	if !ok {
		return
	}

	cwBk, ok := cwH.Backend.(*cwbackend.InMemoryBackend)
	if !ok {
		return
	}

	if ec2H, okEC2 := ec2Reg.(*ec2backend.Handler); okEC2 {
		if ec2Bk, isEC2 := ec2H.Backend.(*ec2backend.InMemoryBackend); isEC2 {
			cwBk.SetEC2Actioner(&cwEC2ActionerAdapter{backend: ec2Bk})
			cwH.SetEC2ActionerFactory(func(region string) cwbackend.EC2InstanceActioner {
				if bk, regionOK := ec2H.BackendFor(region).(*ec2backend.InMemoryBackend); regionOK {
					return &cwEC2ActionerAdapter{backend: bk}
				}

				return nil
			})
		}
	}

	if asgH, okASG := asgReg.(*autoscalingbackend.Handler); okASG {
		if asgBk, isASG := asgH.Backend.(*autoscalingbackend.InMemoryBackend); isASG {
			cwBk.SetAutoScalingExecutor(&cwAutoScalingAdapter{handler: asgH, backend: asgBk})
		}
	}
}

// fisAlarmStateSubscriber pins the compile-time check that CloudWatch's
// Handler satisfies fisbackend.AlarmStateSubscriber structurally, with
// no adapter needed: both sides of the interface are designed in this repo, so
// their SubscribeAlarmStateChange signatures are kept identical on purpose.
var _ fisbackend.AlarmStateSubscriber = (*cwbackend.Handler)(nil)

// wireFISStopConditions connects FIS experiment stop conditions to CloudWatch's
// alarm-state-change subscription, so an experiment stops when the alarm named
// by its "aws:cloudwatch:alarm" stop condition transitions to ALARM
// (gopherstack-x842, gopherstack-9939). Without this wiring, stop conditions are
// validated and stored but experiments never react to the alarm they name.
func wireFISStopConditions(fisReg, cwReg service.Registerable) {
	type alarmStateSubscriberSetter interface {
		SetAlarmStateSubscriber(fisbackend.AlarmStateSubscriber)
	}

	setter, ok := fisReg.(alarmStateSubscriberSetter)
	if !ok {
		return
	}

	cwH, ok := cwReg.(*cwbackend.Handler)
	if !ok {
		return
	}

	setter.SetAlarmStateSubscriber(cwH)
}

// cwEC2ActionerAdapter adapts the EC2 backend to the cloudwatch.EC2InstanceActioner interface.
type cwEC2ActionerAdapter struct {
	backend *ec2backend.InMemoryBackend
}

func (a *cwEC2ActionerAdapter) StopInstances(ids []string) error {
	_, err := a.backend.StopInstances(ids)

	return err
}

func (a *cwEC2ActionerAdapter) TerminateInstances(ids []string) error {
	_, err := a.backend.TerminateInstances(ids)

	return err
}

func (a *cwEC2ActionerAdapter) RebootInstances(ids []string) error {
	return a.backend.RebootInstances(ids)
}

// cwAutoScalingAdapter adapts the Auto Scaling backend to the
// cloudwatch.AutoScalingPolicyExecutor interface.
type cwAutoScalingAdapter struct {
	handler *autoscalingbackend.Handler
	backend *autoscalingbackend.InMemoryBackend
}

// ExecuteScalingPolicyInRegion runs the policy in region's Auto Scaling backend.
func (a *cwAutoScalingAdapter) ExecuteScalingPolicyInRegion(region, asgName, policyName string) error {
	bk, ok := regionpeers.Backend[*autoscalingbackend.InMemoryBackend](a.handler.BackendFor, region)
	if !ok {
		bk = a.backend
	}

	return bk.ExecutePolicy(autoscalingbackend.ExecutePolicyInput{
		AutoScalingGroupName: asgName,
		PolicyName:           policyName,
	})
}

func (a *cwAutoScalingAdapter) ExecuteScalingPolicy(asgName, policyName string) error {
	return a.backend.ExecutePolicy(autoscalingbackend.ExecutePolicyInput{
		AutoScalingGroupName: asgName,
		PolicyName:           policyName,
	})
}

// wireAutoScalingEC2 wires Auto Scaling to the EC2 backend so scale-out
// launches real (mock) EC2 instances and scale-in terminates them there too,
// keeping EC2 DescribeInstances consistent with Auto Scaling group
// membership instead of Auto Scaling fabricating instance IDs with no EC2
// backing.
func wireAutoScalingEC2(asgReg, ec2Reg service.Registerable) {
	asgH, ok := asgReg.(*autoscalingbackend.Handler)
	if !ok {
		return
	}

	asgBk, ok := asgH.Backend.(*autoscalingbackend.InMemoryBackend)
	if !ok {
		return
	}

	ec2H, ok := ec2Reg.(*ec2backend.Handler)
	if !ok {
		return
	}

	ec2Bk, ok := ec2H.Backend.(*ec2backend.InMemoryBackend)
	if !ok {
		return
	}

	asgBk.SetEC2Launcher(&ec2AutoScalingLauncherAdapter{handler: ec2H, backend: ec2Bk})
	asgBk.SetInstanceTypeResolver(&ec2AutoScalingInstanceTypeResolverAdapter{backend: ec2Bk})
}

// elbv2TargetRegistrarAdapter holds the ELBv2 backend and target-port
// resolution logic shared by the Auto Scaling and ECS ELBv2 registrar
// adapters below. Both need to translate a package-local ELBTarget (ID +
// optional port) into an elbv2.Target, defaulting an omitted (zero) port to
// the target group's own configured port: the elbv2 backend's
// RegisterTargets/DeregisterTargets methods, unlike its HTTP handlers (see
// defaultTargetPorts in services/elbv2/handler.go), do not default the port
// themselves, and these adapters call the backend methods directly.
type elbv2TargetRegistrarAdapter struct {
	handler *elbv2backend.Handler
	home    *elbv2backend.InMemoryBackend
}

func (a *elbv2TargetRegistrarAdapter) backendFor(tgArn string) *elbv2backend.InMemoryBackend {
	return regionalELBv2Backend(a.handler, a.home)(common.ARNRegion(tgArn))
}

func (a *elbv2TargetRegistrarAdapter) port(tgArn string, targetPort int) int32 {
	if targetPort != 0 {
		return int32(targetPort) //nolint:gosec // container/instance ports fit in int32
	}

	tgs, err := a.backendFor(tgArn).DescribeTargetGroups([]string{tgArn}, nil, "")
	if err != nil || len(tgs) == 0 {
		return 0
	}

	return tgs[0].Port
}

// wireAutoScalingELBv2 wires Auto Scaling to the ELBv2 backend so instances
// added to or removed from a group's TargetGroupARNs (via scale-out/in,
// TerminateInstanceInAutoScalingGroup, Attach/DetachInstances, and
// Attach/DetachLoadBalancerTargetGroups) register/deregister as real ELBv2
// targets, instead of TargetGroupARNs being stored and echoed with no effect
// on ELBv2 DescribeTargetHealth.
func wireAutoScalingELBv2(asgReg, elbv2Reg service.Registerable) {
	asgH, ok := asgReg.(*autoscalingbackend.Handler)
	if !ok {
		return
	}

	asgBk, ok := asgH.Backend.(*autoscalingbackend.InMemoryBackend)
	if !ok {
		return
	}

	elbv2H, ok := elbv2Reg.(*elbv2backend.Handler)
	if !ok {
		return
	}

	elbv2Bk, ok := elbv2H.Backend.(*elbv2backend.InMemoryBackend)
	if !ok {
		return
	}

	asgBk.SetELBv2Registrar(&autoscalingELBv2RegistrarAdapter{
		elbv2TargetRegistrarAdapter{handler: elbv2H, home: elbv2Bk},
	})
}

// wireAutoScalingELB wires Auto Scaling to the classic ELB backend so
// instances added to or removed from a group's LoadBalancerNames (via
// scale-out/in, TerminateInstanceInAutoScalingGroup, Attach/DetachInstances,
// and Attach/DetachLoadBalancers) register/deregister as real classic ELB
// instances, instead of LoadBalancerNames being stored and echoed with no
// effect on ELB DescribeInstanceHealth.
func wireAutoScalingELB(asgReg, elbReg service.Registerable) {
	asgH, ok := asgReg.(*autoscalingbackend.Handler)
	if !ok {
		return
	}

	asgBk, ok := asgH.Backend.(*autoscalingbackend.InMemoryBackend)
	if !ok {
		return
	}

	elbH, ok := elbReg.(*elbbackend.Handler)
	if !ok {
		return
	}

	elbBk, ok := elbH.Backend.(*elbbackend.InMemoryBackend)
	if !ok {
		return
	}

	asgBk.SetELBRegistrar(&autoscalingELBRegistrarAdapter{backend: elbBk})
}

// autoscalingELBRegistrarAdapter adapts the classic ELB backend to the
// autoscaling.ELBInstanceRegistrar interface.
type autoscalingELBRegistrarAdapter struct {
	backend *elbbackend.InMemoryBackend
}

func (a *autoscalingELBRegistrarAdapter) RegisterInstances(
	ctx context.Context, loadBalancerName string, instanceIDs []string,
) error {
	_, err := a.backend.RegisterInstancesWithLoadBalancer(ctx, loadBalancerName, toELBInstances(instanceIDs))

	return err
}

func (a *autoscalingELBRegistrarAdapter) DeregisterInstances(
	ctx context.Context, loadBalancerName string, instanceIDs []string,
) error {
	_, err := a.backend.DeregisterInstancesFromLoadBalancer(ctx, loadBalancerName, toELBInstances(instanceIDs))

	return err
}

func toELBInstances(instanceIDs []string) []elbbackend.Instance {
	out := make([]elbbackend.Instance, len(instanceIDs))
	for i, id := range instanceIDs {
		out[i] = elbbackend.Instance{InstanceID: id}
	}

	return out
}

// autoscalingELBv2RegistrarAdapter adapts the ELBv2 backend to the
// autoscaling.ELBv2TargetRegistrar interface.
type autoscalingELBv2RegistrarAdapter struct {
	elbv2TargetRegistrarAdapter
}

func (a *autoscalingELBv2RegistrarAdapter) RegisterTargets(
	_ context.Context, tgArn string, targets []autoscalingbackend.ELBTarget,
) error {
	return a.backendFor(tgArn).RegisterTargets(tgArn, a.toELBv2Targets(tgArn, targets))
}

func (a *autoscalingELBv2RegistrarAdapter) DeregisterTargets(
	_ context.Context, tgArn string, targets []autoscalingbackend.ELBTarget,
) error {
	return a.backendFor(tgArn).DeregisterTargets(tgArn, a.toELBv2Targets(tgArn, targets))
}

func (a *autoscalingELBv2RegistrarAdapter) toELBv2Targets(
	tgArn string, targets []autoscalingbackend.ELBTarget,
) []elbv2backend.Target {
	out := make([]elbv2backend.Target, len(targets))
	for i, t := range targets {
		out[i] = elbv2backend.Target{ID: t.ID, Port: a.port(tgArn, t.Port)}
	}

	return out
}

// wireECSELBv2 wires ECS to the ELBv2 backend so tasks belonging to a
// service with LoadBalancers configured register/deregister as real ELBv2
// targets when they reach/leave RUNNING, instead of Service.LoadBalancers
// being stored and echoed with no effect on ELBv2 DescribeTargetHealth. Only
// awsvpc-mode (Fargate) tasks resolve to a usable target identity (their ENI
// private IP) — see ecs.privateIPFromAttachments; EC2-launch-type tasks are
// skipped rather than registered with a fabricated identity.
func wireECSELBv2(ecsReg, elbv2Reg service.Registerable) {
	ecsH, ok := ecsReg.(*ecsbackend.Handler)
	if !ok {
		return
	}

	ecsBk, ok := ecsH.Backend.(*ecsbackend.InMemoryBackend)
	if !ok {
		return
	}

	elbv2H, ok := elbv2Reg.(*elbv2backend.Handler)
	if !ok {
		return
	}

	elbv2Bk, ok := elbv2H.Backend.(*elbv2backend.InMemoryBackend)
	if !ok {
		return
	}

	ecsBk.SetELBv2Registrar(&ecsELBv2RegistrarAdapter{
		elbv2TargetRegistrarAdapter{handler: elbv2H, home: elbv2Bk},
	})
}

// ecsELBv2RegistrarAdapter adapts the ELBv2 backend to the
// ecs.ELBv2TargetRegistrar interface.
type ecsELBv2RegistrarAdapter struct {
	elbv2TargetRegistrarAdapter
}

func (a *ecsELBv2RegistrarAdapter) RegisterTargets(
	_ context.Context, tgArn string, targets []ecsbackend.ELBTarget,
) error {
	return a.backendFor(tgArn).RegisterTargets(tgArn, a.toELBv2Targets(tgArn, targets))
}

func (a *ecsELBv2RegistrarAdapter) DeregisterTargets(
	_ context.Context, tgArn string, targets []ecsbackend.ELBTarget,
) error {
	return a.backendFor(tgArn).DeregisterTargets(tgArn, a.toELBv2Targets(tgArn, targets))
}

// TargetHealthState implements ecs.ELBv2TargetHealthReader.
func (a *ecsELBv2RegistrarAdapter) TargetHealthState(
	_ context.Context, tgArn string, target ecsbackend.ELBTarget,
) (string, bool) {
	descs, err := a.backendFor(tgArn).DescribeTargetHealth(tgArn)
	if err != nil {
		return "", false
	}

	port := a.port(tgArn, target.Port)

	for _, d := range descs {
		if d.Target.ID == target.ID && d.Target.Port == port {
			return d.HealthState, true
		}
	}

	return "", false
}

func (a *ecsELBv2RegistrarAdapter) toELBv2Targets(
	tgArn string, targets []ecsbackend.ELBTarget,
) []elbv2backend.Target {
	out := make([]elbv2backend.Target, len(targets))
	for i, t := range targets {
		out[i] = elbv2backend.Target{ID: t.ID, Port: a.port(tgArn, t.Port)}
	}

	return out
}

// ec2AutoScalingLauncherAdapter adapts the EC2 backend to the
// autoscaling.EC2Launcher interface, translating an
// autoscaling.InstanceLaunchSpec into an EC2 RunInstances call (and tagging
// the results) and an autoscaling instance-ID list into an EC2
// TerminateInstances call.
type ec2AutoScalingLauncherAdapter struct {
	handler *ec2backend.Handler
	backend *ec2backend.InMemoryBackend
}

func (a *ec2AutoScalingLauncherAdapter) backendFor(ctx context.Context) *ec2backend.InMemoryBackend {
	return regionalEC2Backend(a.handler, a.backend)(awsmeta.Region(ctx))
}

func (a *ec2AutoScalingLauncherAdapter) LaunchInstances(
	ctx context.Context, spec autoscalingbackend.InstanceLaunchSpec, count int,
) ([]string, error) {
	bk := a.backendFor(ctx)

	instances, err := bk.RunInstances(spec.ImageID, spec.InstanceType, spec.SubnetID, count)
	if err != nil {
		return nil, err
	}

	ids := make([]string, len(instances))
	for i, inst := range instances {
		ids[i] = inst.ID
		if spec.KeyName != "" || len(spec.SecurityGroups) > 0 {
			if cfgErr := bk.SetInstanceLaunchConfig(inst.ID, spec.KeyName, spec.SecurityGroups); cfgErr != nil {
				return ids, fmt.Errorf("setting launch config for instance %s: %w", inst.ID, cfgErr)
			}
		}
	}

	if len(spec.Tags) > 0 {
		if tagErr := bk.CreateTags(ids, spec.Tags); tagErr != nil {
			return ids, tagErr
		}
	}

	return ids, nil
}

func (a *ec2AutoScalingLauncherAdapter) TerminateInstances(ctx context.Context, ids []string) error {
	_, err := a.backendFor(ctx).TerminateInstances(ids)

	return err
}

func (a *ec2AutoScalingLauncherAdapter) ResolveLaunchTemplate(
	ctx context.Context, id, name, version string,
) (string, string, error) {
	idOrName := id
	if idOrName == "" {
		idOrName = name
	}

	lt, err := a.backendFor(ctx).GetLaunchTemplate(idOrName, version)
	if err != nil {
		return "", "", err
	}

	return lt.ImageID, lt.InstanceType, nil
}

// ec2AutoScalingInstanceTypeResolverAdapter adapts ec2's real instance-type
// catalog engine (InstanceRequirementsQuery/MatchInstanceTypes,
// services/ec2/instance_requirements_export.go) to the autoscaling.
// InstanceTypeResolver interface, so a MixedInstancesPolicy override's
// InstanceRequirements resolves against ec2's actual catalog
// (services/ec2/instance_type_catalog.go) instead of being ignored --
// gopherstack-jgrn6.
type ec2AutoScalingInstanceTypeResolverAdapter struct {
	backend *ec2backend.InMemoryBackend
}

func (a *ec2AutoScalingInstanceTypeResolverAdapter) ResolveInstanceTypes(
	req autoscalingbackend.InstanceRequirements, architectures, virtualizationTypes []string,
) []string {
	return a.backend.MatchInstanceTypes(toEC2InstanceRequirementsQuery(req, architectures, virtualizationTypes))
}

// toEC2InstanceRequirementsQuery converts an autoscaling InstanceRequirements
// (types per aws-sdk-go-v2/service/autoscaling@v1.70.4 types.go
// InstanceRequirements, types.go:1267) into ec2's InstanceRequirementsQuery.
// SpotMaxPricePercentageOverLowestPrice,
// OnDemandMaxPricePercentageOverLowestPrice,
// MaxSpotPriceAsPercentageOfOptimalOnDemandPrice, NetworkBandwidthGbps, and
// BaselinePerformanceFactors have no counterpart in ec2's matching engine (no
// price catalog is modeled, and instanceTypeMatchesRequirements never
// filters on network bandwidth -- see InstanceRequirementsQuery's doc
// comment), so they are intentionally dropped here rather than silently
// ignored deeper in ec2.
func toEC2InstanceRequirementsQuery(
	req autoscalingbackend.InstanceRequirements, architectures, virtualizationTypes []string,
) ec2backend.InstanceRequirementsQuery {
	q := ec2backend.InstanceRequirementsQuery{
		ArchTypes:                architectures,
		VirtTypes:                virtualizationTypes,
		BareMetal:                req.BareMetal,
		LocalStorage:             req.LocalStorage,
		BurstablePerformance:     req.BurstablePerformance,
		AcceleratorTypes:         req.AcceleratorTypes,
		LocalStorageTypes:        req.LocalStorageTypes,
		AcceleratorNames:         req.AcceleratorNames,
		AcceleratorManufacturers: req.AcceleratorManufacturers,
		InstanceGenerations:      req.InstanceGenerations,
		AllowedInstanceTypes:     req.AllowedInstanceTypes,
		ExcludedInstanceTypes:    req.ExcludedInstanceTypes,
		CPUManufacturers:         req.CPUManufacturers,
		RequireHibernateSupport:  req.RequireHibernateSupport != nil && *req.RequireHibernateSupport,
	}

	applyEC2IntRange(&q.VCpuMin, &q.VCpuMax, &q.VCpuMaxSet, req.VCpuCount)
	applyEC2IntRange(&q.MemMin, &q.MemMax, &q.MemMaxSet, req.MemoryMiB)
	applyEC2IntRange(&q.AcceleratorCountMin, &q.AcceleratorCountMax, &q.AcceleratorCountMaxSet, req.AcceleratorCount)
	applyEC2IntRange(
		&q.AcceleratorTotalMemoryMiBMin, &q.AcceleratorTotalMemoryMiBMax,
		&q.AcceleratorTotalMemoryMiBMaxSet, req.AcceleratorTotalMemoryMiB,
	)
	applyEC2IntRange(
		&q.NetworkInterfaceCountMin, &q.NetworkInterfaceCountMax,
		&q.NetworkInterfaceCountMaxSet, req.NetworkInterfaceCount,
	)

	applyEC2FloatRange(
		&q.MemGiBPerVCpuMin, &q.MemGiBPerVCpuMax,
		&q.MemGiBPerVCpuMinSet, &q.MemGiBPerVCpuMaxSet, req.MemoryGiBPerVCpu,
	)
	applyEC2FloatRange(
		&q.TotalLocalStorageGBMin, &q.TotalLocalStorageGBMax,
		&q.TotalLocalStorageGBMinSet, &q.TotalLocalStorageGBMaxSet, req.TotalLocalStorageGB,
	)

	return q
}

// applyEC2IntRange copies r's Min/Max (autoscaling's IntRangeRequest, *int32)
// into minOut/maxOut (int64, matching ec2's instanceRequirementsQuery), only
// setting maxSetOut when Max is present -- mirroring ec2's own
// parseInt64RangeForm, which tracks "max was given" but not "min was given"
// (an absent Min is a legitimate "no minimum", not "unset").
func applyEC2IntRange(minOut, maxOut *int64, maxSetOut *bool, r *autoscalingbackend.IntRangeRequest) {
	if r == nil {
		return
	}

	if r.Min != nil {
		*minOut = int64(*r.Min)
	}

	if r.Max != nil {
		*maxOut = int64(*r.Max)
		*maxSetOut = true
	}
}

// applyEC2FloatRange copies r's Min/Max (autoscaling's FloatRangeRequest)
// into minOut/maxOut plus their "*Set" flags, matching ec2's
// instanceRequirementsQuery fields for MemoryGiBPerVCpu/TotalLocalStorageGB,
// which (unlike the int ranges above) track both bounds' presence.
func applyEC2FloatRange(
	minOut, maxOut *float64, minSetOut, maxSetOut *bool, r *autoscalingbackend.FloatRangeRequest,
) {
	if r == nil {
		return
	}

	if r.Min != nil {
		*minOut = *r.Min
		*minSetOut = true
	}

	if r.Max != nil {
		*maxOut = *r.Max
		*maxSetOut = true
	}
}

// cwSNSPublisherAdapter adapts the SNS backend to the cloudwatch.SNSPublisher interface.
type cwSNSPublisherAdapter struct {
	backend *snsbackend.InMemoryBackend
}

func (a *cwSNSPublisherAdapter) PublishToTopic(topicARN, message string) error {
	_, err := a.backend.Publish(topicARN, message, "CloudWatch Alarm", "", nil)

	return err
}

// cwLambdaInvokerAdapter adapts the Lambda backend to the cloudwatch.LambdaInvoker interface.
type cwLambdaInvokerAdapter struct {
	backend *lambdabackend.InMemoryBackend
}

func (a *cwLambdaInvokerAdapter) InvokeFunction(
	ctx context.Context,
	name, invocationType string,
	payload []byte,
) ([]byte, int, error) {
	return a.backend.InvokeFunction(ctx, name, invocationType, payload)
}
