package observability

import (
	"context"

	"github.com/blackbirdworks/gopherstack/pkgs/regionpeers"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	autoscalingbackend "github.com/blackbirdworks/gopherstack/services/autoscaling"
	cwbackend "github.com/blackbirdworks/gopherstack/services/cloudwatch"
	ec2backend "github.com/blackbirdworks/gopherstack/services/ec2"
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
