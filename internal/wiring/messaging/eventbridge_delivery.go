package messaging

import (
	"context"
	"encoding/json/v2"
	"errors"
	"strings"
	"time"

	"github.com/blackbirdworks/gopherstack/internal/wiring/common"
	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	cwlogsbackend "github.com/blackbirdworks/gopherstack/services/cloudwatchlogs"
	ecsbackend "github.com/blackbirdworks/gopherstack/services/ecs"
	ebbackend "github.com/blackbirdworks/gopherstack/services/eventbridge"
	firehosebackend "github.com/blackbirdworks/gopherstack/services/firehose"
	kinesisbackend "github.com/blackbirdworks/gopherstack/services/kinesis"
	lambdabackend "github.com/blackbirdworks/gopherstack/services/lambda"
	snsbackend "github.com/blackbirdworks/gopherstack/services/sns"
	sqsbackend "github.com/blackbirdworks/gopherstack/services/sqs"
	sfnbackend "github.com/blackbirdworks/gopherstack/services/stepfunctions"
)

// wireEventBridgeDelivery connects EventBridge fan-out to Lambda, SQS, SNS, Kinesis Data Streams,
// Kinesis Data Firehose, ECS, Step Functions, CloudWatch Logs, and API Destination targets.
// ebReg, lambdaReg, sqsReg, snsReg, kinesisReg, firehoseReg, ecsReg, sfnReg, cwlogsReg must be the
// service.Registerable values returned by their respective providers.
func wireEventBridgeDelivery(
	ebReg, lambdaReg, sqsReg, snsReg, kinesisReg, firehoseReg, ecsReg, sfnReg, cwlogsReg service.Registerable,
) {
	ebH, ok := ebReg.(*ebbackend.Handler)
	if !ok {
		return
	}

	ebBk, bkOk := ebH.Backend.(*ebbackend.InMemoryBackend)
	if !bkOk {
		return
	}

	dt := &ebbackend.DeliveryTargets{}

	wireEventBridgeCoreTargets(dt, lambdaReg, sqsReg, snsReg)
	wireEventBridgeExtendedTargets(dt, kinesisReg, firehoseReg, ecsReg, sfnReg, cwlogsReg)

	// EventBridge itself resolves and rate-limits API destinations, so the backend
	// satisfies eventbridge.APIDestinationResolver directly.
	dt.APIDestinations = ebBk

	ebBk.SetDeliveryTargets(dt)
}

// wireEventBridgeCoreTargets populates the Lambda, SQS, and SNS delivery targets.
func wireEventBridgeCoreTargets(dt *ebbackend.DeliveryTargets, lambdaReg, sqsReg, snsReg service.Registerable) {
	if lambdaH, lambdaOk := lambdaReg.(*lambdabackend.Handler); lambdaOk {
		if lambdaBk, bkOk := lambdaH.Backend.(*lambdabackend.InMemoryBackend); bkOk {
			dt.Lambda = lambdaBk
		}
	}

	if sqsH, sqsOk := sqsReg.(*sqsbackend.Handler); sqsOk {
		if sqsBk, bkOk := sqsH.Backend.(*sqsbackend.InMemoryBackend); bkOk {
			dt.SQS = NewSQSSender(sqsBk)
		}
	}

	if snsH, snsOk := snsReg.(*snsbackend.Handler); snsOk {
		if snsBk, bkOk := snsH.Backend.(*snsbackend.InMemoryBackend); bkOk {
			dt.SNS = NewSNSPublisher(snsBk)
		}
	}
}

// wireEventBridgeExtendedTargets populates the Kinesis Data Streams, Kinesis Data Firehose,
// ECS, Step Functions, and CloudWatch Logs delivery targets.
func wireEventBridgeExtendedTargets(
	dt *ebbackend.DeliveryTargets, kinesisReg, firehoseReg, ecsReg, sfnReg, cwlogsReg service.Registerable,
) {
	if kinesisH, kinesisOk := kinesisReg.(*kinesisbackend.Handler); kinesisOk {
		if kinesisBk, bkOk := kinesisH.Backend.(*kinesisbackend.InMemoryBackend); bkOk {
			dt.KinesisStream = NewEventBridgeKinesisTarget(kinesisBk)
		}
	}

	if firehoseH, firehoseOk := firehoseReg.(*firehosebackend.Handler); firehoseOk {
		if firehoseBk, bkOk := firehoseH.Backend.(*firehosebackend.InMemoryBackend); bkOk {
			dt.KinesisFirehose = &ebFirehoseAdapter{backend: firehoseBk}
		}
	}

	if ecsH, ecsOk := ecsReg.(*ecsbackend.Handler); ecsOk {
		if ecsBk, bkOk := ecsH.Backend.(*ecsbackend.InMemoryBackend); bkOk {
			dt.ECS = NewEventBridgeECSTarget(ecsBk, ecsH)
		}
	}

	if sfnH, sfnOk := sfnReg.(*sfnbackend.Handler); sfnOk {
		if sfnBk, bkOk := sfnH.Backend.(*sfnbackend.InMemoryBackend); bkOk {
			dt.StepFunctions = &sfnbackend.EBStartExecutionAdapter{B: sfnBk}
		}
	}

	if cwlogsH, cwlogsOk := cwlogsReg.(*cwlogsbackend.Handler); cwlogsOk {
		if cwlogsBk, bkOk := cwlogsH.Backend.(*cwlogsbackend.InMemoryBackend); bkOk {
			dt.CloudWatchLogs = &ebCloudWatchLogsAdapter{backend: cwlogsBk}
		}
	}
}

// sqsSenderAdapter adapts the SQS backend to the eventbridge.SQSSender interface.
type sqsSenderAdapter struct {
	backend *sqsbackend.InMemoryBackend
}

func (a *sqsSenderAdapter) SendMessageToQueue(
	ctx context.Context,
	queueARN, messageBody string,
) error {
	done := common.TraceSQSDelivery(ctx, queueARN)
	// Convert SQS ARN to queue name (last segment after ':').
	queueURL := common.SQSQueueURL(queueARN)
	_, err := a.backend.SendMessage(&sqsbackend.SendMessageInput{
		QueueURL:    queueURL,
		Region:      common.ARNRegion(queueARN),
		MessageBody: messageBody,
	})
	done(err)

	return err
}

// SendMessageWithAttributes implements eventbridge.SQSAttributeSender for DLQ error attributes.
func (a *sqsSenderAdapter) SendMessageWithAttributes(
	_ context.Context,
	queueARN, messageBody string,
	attrs map[string]string,
) error {
	msgAttrs := make(map[string]sqsbackend.MessageAttributeValue, len(attrs))
	for k, v := range attrs {
		msgAttrs[k] = sqsbackend.MessageAttributeValue{DataType: "String", StringValue: v}
	}

	_, err := a.backend.SendMessage(&sqsbackend.SendMessageInput{
		QueueURL:          common.SQSQueueURL(queueARN),
		Region:            common.ARNRegion(queueARN),
		MessageBody:       messageBody,
		MessageAttributes: msgAttrs,
	})

	return err
}

// SendMessageToFIFOQueue adapts the SQS backend to the scheduler.SQSFIFOSender interface.
func (a *sqsSenderAdapter) SendMessageToFIFOQueue(
	_ context.Context,
	queueARN, messageBody, messageGroupID string,
) error {
	queueURL := common.SQSQueueURL(queueARN)
	_, err := a.backend.SendMessage(&sqsbackend.SendMessageInput{
		QueueURL:       queueURL,
		Region:         common.ARNRegion(queueARN),
		MessageBody:    messageBody,
		MessageGroupID: messageGroupID,
	})

	return err
}

// snsPublisherAdapter adapts the SNS backend to the eventbridge.SNSPublisher interface.
type snsPublisherAdapter struct {
	backend *snsbackend.InMemoryBackend
}

func (a *snsPublisherAdapter) PublishToTopic(ctx context.Context, topicARN, message string) error {
	_, err := a.backend.PublishContext(ctx, topicARN, message, "", "", nil)

	return err
}

// ebKinesisStreamAdapter adapts the Kinesis backend to the eventbridge.KinesisStreamPublisher interface.
type ebKinesisStreamAdapter struct {
	backend *kinesisbackend.InMemoryBackend
}

func (a *ebKinesisStreamAdapter) PutRecord(ctx context.Context, streamARN, partitionKey, data string) error {
	ctx, streamName := KinesisRefContext(ctx, streamARN)

	_, err := a.backend.PutRecord(ctx, &kinesisbackend.PutRecordInput{
		StreamName:   streamName,
		PartitionKey: partitionKey,
		Data:         []byte(data),
	})

	return err
}

// ebFirehoseAdapter adapts the Firehose backend to the eventbridge.KinesisFirehosePublisher interface.
type ebFirehoseAdapter struct {
	backend *firehosebackend.InMemoryBackend
}

func (a *ebFirehoseAdapter) PutRecord(ctx context.Context, deliveryStreamARN, data string) error {
	// Convert Firehose delivery stream ARN to stream name (last segment after '/').
	parts := strings.Split(deliveryStreamARN, "/")
	streamName := parts[len(parts)-1]

	return a.backend.PutRecord(common.InRegion(ctx, common.ARNRegion(deliveryStreamARN)), streamName, []byte(data))
}

// ebECSTaskRunnerAdapter adapts the ECS backend to the eventbridge.ECSTaskRunner
// and eventbridge.ECSTaskRunnerWithParams interfaces.
type ebECSTaskRunnerAdapter struct {
	backend *ecsbackend.InMemoryBackend
	handler *ecsbackend.Handler
}

func (a *ebECSTaskRunnerAdapter) RunTask(ctx context.Context, clusterARN string, payload []byte) error {
	return a.RunTaskWithParams(ctx, clusterARN, nil, payload)
}

func convertEcsNetworkConfig(cfg *ebbackend.NetworkConfiguration) *ecsbackend.NetworkConfiguration {
	if cfg == nil || cfg.AwsvpcConfiguration == nil {
		return nil
	}

	return &ecsbackend.NetworkConfiguration{
		AwsvpcConfiguration: &ecsbackend.AwsvpcConfiguration{
			AssignPublicIP: cfg.AwsvpcConfiguration.AssignPublicIP,
			Subnets:        cfg.AwsvpcConfiguration.Subnets,
			SecurityGroups: cfg.AwsvpcConfiguration.SecurityGroups,
		},
	}
}

func convertEcsPlacementConstraints(pcs []ebbackend.PlacementConstraint) []ecsbackend.PlacementConstraint {
	if len(pcs) == 0 {
		return nil
	}

	out := make([]ecsbackend.PlacementConstraint, len(pcs))
	for i, pc := range pcs {
		out[i] = ecsbackend.PlacementConstraint{
			Type:       pc.Type,
			Expression: pc.Expression,
		}
	}

	return out
}

func convertEcsPlacementStrategy(pss []ebbackend.PlacementStrategy) []ecsbackend.PlacementStrategy {
	if len(pss) == 0 {
		return nil
	}

	out := make([]ecsbackend.PlacementStrategy, len(pss))
	for i, ps := range pss {
		out[i] = ecsbackend.PlacementStrategy{
			Type:  ps.Type,
			Field: ps.Field,
		}
	}

	return out
}

func convertEcsCapacityProviderStrategy(
	cps []ebbackend.CapacityProviderStrategyItem,
) []ecsbackend.CapacityProviderStrategyItem {
	if len(cps) == 0 {
		return nil
	}

	out := make([]ecsbackend.CapacityProviderStrategyItem, len(cps))
	for i, cp := range cps {
		out[i] = ecsbackend.CapacityProviderStrategyItem{
			CapacityProvider: cp.CapacityProvider,
			Base:             int(cp.Base),
			Weight:           int(cp.Weight),
		}
	}

	return out
}

func convertEcsTags(tags []ebbackend.EcsTag) []ecsbackend.Tag {
	if len(tags) == 0 {
		return nil
	}

	out := make([]ecsbackend.Tag, len(tags))
	for i, t := range tags {
		out[i] = ecsbackend.Tag{
			Key:   t.Key,
			Value: t.Value,
		}
	}

	return out
}

func buildECSRunInput(
	clusterARN string,
	params *ebbackend.EcsParameters,
	payload []byte,
) ecsbackend.RunTaskInput {
	var input map[string]any
	if len(payload) > 0 {
		_ = json.Unmarshal(payload, &input, jsonx.V1())
	}

	runInput := ecsbackend.RunTaskInput{
		Cluster: clusterARN,
	}

	if params != nil {
		runInput.TaskDefinition = params.TaskDefinitionArn
		runInput.LaunchType = params.LaunchType
		runInput.Group = params.Group
		runInput.PlatformVersion = params.PlatformVersion
		runInput.PropagateTags = params.PropagateTags
		runInput.EnableECSManagedTags = params.EnableECSManagedTags
		runInput.EnableExecuteCommand = params.EnableExecuteCommand
		runInput.Count = int(params.TaskCount)
		runInput.NetworkConfiguration = convertEcsNetworkConfig(params.NetworkConfiguration)
		runInput.PlacementConstraints = convertEcsPlacementConstraints(params.PlacementConstraints)
		runInput.PlacementStrategy = convertEcsPlacementStrategy(params.PlacementStrategy)
		runInput.CapacityProviderStrategy = convertEcsCapacityProviderStrategy(params.CapacityProviderStrategy)
		runInput.Tags = convertEcsTags(params.Tags)
	}

	if runInput.TaskDefinition == "" && input != nil {
		if td, ok := input["TaskDefinition"].(string); ok {
			runInput.TaskDefinition = td
		}
	}
	if runInput.LaunchType == "" && input != nil {
		if lt, ok := input["LaunchType"].(string); ok {
			runInput.LaunchType = lt
		}
	}

	return runInput
}

func (a *ebECSTaskRunnerAdapter) RunTaskWithParams(
	_ context.Context,
	clusterARN string,
	params *ebbackend.EcsParameters,
	payload []byte,
) error {
	runInput := buildECSRunInput(clusterARN, params, payload)
	bk := a.backend

	if a.handler != nil {
		if regional, ok := a.handler.BackendFor(common.ARNRegion(clusterARN)).(*ecsbackend.InMemoryBackend); ok {
			bk = regional
		}
	}

	_, _, err := bk.RunTask(runInput)

	return err
}

// ebCloudWatchLogsAdapter adapts the CloudWatch Logs backend to the
// eventbridge.CloudWatchLogsPublisher interface.
type ebCloudWatchLogsAdapter struct {
	backend *cwlogsbackend.InMemoryBackend
}

func (a *ebCloudWatchLogsAdapter) PutLogEvents(
	ctx context.Context,
	logGroupName, logStreamName string,
	logEvents []any,
) error {
	if _, err := a.backend.CreateLogStream(ctx, logGroupName, logStreamName); err != nil &&
		!errors.Is(err, cwlogsbackend.ErrLogStreamAlreadyExist) {
		return err
	}

	now := time.Now().UnixMilli()
	events := make([]cwlogsbackend.InputLogEvent, 0, len(logEvents))

	for _, e := range logEvents {
		message, _ := e.(string)
		events = append(events, cwlogsbackend.InputLogEvent{
			Message:   message,
			Timestamp: now,
		})
	}

	_, err := a.backend.PutLogEvents(ctx, logGroupName, logStreamName, "", events)

	return err
}
