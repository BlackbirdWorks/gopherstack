package app

import (
	"context"
	"encoding/json/v2"
	"errors"
	"strings"
	"time"

	"github.com/blackbirdworks/gopherstack/pkgs/config"
	snsevents "github.com/blackbirdworks/gopherstack/pkgs/events"
	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	awsconfigbackend "github.com/blackbirdworks/gopherstack/services/awsconfig"
	cwbackend "github.com/blackbirdworks/gopherstack/services/cloudwatch"
	cwlogsbackend "github.com/blackbirdworks/gopherstack/services/cloudwatchlogs"
	ecsbackend "github.com/blackbirdworks/gopherstack/services/ecs"
	ebbackend "github.com/blackbirdworks/gopherstack/services/eventbridge"
	firehosebackend "github.com/blackbirdworks/gopherstack/services/firehose"
	kinesisbackend "github.com/blackbirdworks/gopherstack/services/kinesis"
	lambdabackend "github.com/blackbirdworks/gopherstack/services/lambda"
	s3backend "github.com/blackbirdworks/gopherstack/services/s3"
	sesbackend "github.com/blackbirdworks/gopherstack/services/ses"
	sesv2backend "github.com/blackbirdworks/gopherstack/services/sesv2"
	snsbackend "github.com/blackbirdworks/gopherstack/services/sns"
	sqsbackend "github.com/blackbirdworks/gopherstack/services/sqs"
	sfnbackend "github.com/blackbirdworks/gopherstack/services/stepfunctions"
)

// wireSNSToSQS connects the SNS publish emitter to the SQS delivery handler so
// that messages published to SNS topics are delivered to subscribed SQS queues.
// snsReg and sqsReg must be the service.Registerable values returned by their
// respective providers (indices 5 and 6 in the services slice).
func wireSNSToSQS(snsReg, sqsReg service.Registerable) {
	snsH, ok1 := snsReg.(*snsbackend.Handler)
	sqsH, ok2 := sqsReg.(*sqsbackend.Handler)

	if !ok1 || !ok2 {
		return
	}

	snsBk, ok3 := snsH.Backend.(*snsbackend.InMemoryBackend)
	sqsBk, ok4 := sqsH.Backend.(*sqsbackend.InMemoryBackend)

	if !ok3 || !ok4 {
		return
	}

	emitter := snsevents.NewInMemoryEmitter[*snsevents.SNSPublishedEvent]()
	snsBk.SetPublishEmitter(emitter)
	sqsBk.SubscribeToSNS(emitter)
}

// wireSNSToLambdaFirehose connects the SNS backend to Lambda and Firehose so that
// Lambda- and Firehose-protocol subscriptions actually receive published messages,
// and wires an SQS sender so failed Lambda/Firehose deliveries with a RedrivePolicy
// land in the subscription's dead-letter queue. This is independent of wireSNSToSQS:
// that function wires the SNS→SQS *subscription* delivery path via a publish emitter,
// while the SQS sender wired here only serves DLQ redelivery on failed Lambda/Firehose
// invocations (SNS backend's sqsSender field), so there is no overlap or double-wiring.
func wireSNSToLambdaFirehose(snsReg, lambdaReg, firehoseReg, sqsReg service.Registerable) {
	snsH, ok := snsReg.(*snsbackend.Handler)
	if !ok {
		return
	}

	snsBk, ok := snsH.Backend.(*snsbackend.InMemoryBackend)
	if !ok {
		return
	}

	if lambdaH, lambdaOk := lambdaReg.(*lambdabackend.Handler); lambdaOk {
		if lambdaBk, bkOk := lambdaH.Backend.(*lambdabackend.InMemoryBackend); bkOk {
			snsBk.SetLambdaBackend(lambdaBk)
		}
	}

	if firehoseH, firehoseOk := firehoseReg.(*firehosebackend.Handler); firehoseOk {
		if firehoseBk, bkOk := firehoseH.Backend.(*firehosebackend.InMemoryBackend); bkOk {
			snsBk.SetFirehoseBackend(&snsFirehosePutterAdapter{backend: firehoseBk})
		}
	}

	if sqsH, sqsOk := sqsReg.(*sqsbackend.Handler); sqsOk {
		if sqsBk, bkOk := sqsH.Backend.(*sqsbackend.InMemoryBackend); bkOk {
			snsBk.SetSQSSender(&sqsSenderAdapter{backend: sqsBk})

			// Wire the DLQ existence checker so SetSubscriptionAttributes
			// rejects a RedrivePolicy naming a nonexistent SQS queue, matching
			// real SNS instead of silently accepting it.
			snsBk.SetSQSChecker(&sqsQueueCheckerAdapter{backend: sqsBk})
		}
	}
}

// sqsQueueCheckerAdapter adapts the SQS backend to the sns.SQSQueueChecker interface.
type sqsQueueCheckerAdapter struct {
	backend *sqsbackend.InMemoryBackend
}

func (a *sqsQueueCheckerAdapter) QueueExists(_ context.Context, queueARN string) (bool, error) {
	return a.backend.QueueExists(queueARN), nil
}

// snsFirehosePutterAdapter adapts the Firehose backend to the sns.FirehosePutter
// interface, which omits the context parameter that the Firehose backend's
// PutRecordBatch requires.
type snsFirehosePutterAdapter struct {
	backend *firehosebackend.InMemoryBackend
}

func (a *snsFirehosePutterAdapter) PutRecordBatch(streamName string, records [][]byte) (int, error) {
	return a.backend.PutRecordBatch(context.Background(), streamName, records)
}

func (a *snsFirehosePutterAdapter) PutRecordBatchInRegion(region, streamName string, records [][]byte) (int, error) {
	return a.backend.PutRecordBatch(inRegion(context.Background(), region), streamName, records)
}

// wireSQSMetrics wires the CloudWatch metric emitter into the SQS backend so that
// SendMessage, ReceiveMessage, and DeleteMessage operations emit CloudWatch metrics.
func wireSQSMetrics(sqsReg, cwReg service.Registerable) {
	sqsH, ok1 := sqsReg.(*sqsbackend.Handler)
	cwH, ok2 := cwReg.(*cwbackend.Handler)

	if !ok1 || !ok2 {
		return
	}

	sqsBk, bkOk := sqsH.Backend.(*sqsbackend.InMemoryBackend)
	if !bkOk {
		return
	}

	sqsBk.SetMetricEmitter(regionalMetricEmitter(cwH))
}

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
			dt.SQS = &sqsSenderAdapter{backend: sqsBk}
		}
	}

	if snsH, snsOk := snsReg.(*snsbackend.Handler); snsOk {
		if snsBk, bkOk := snsH.Backend.(*snsbackend.InMemoryBackend); bkOk {
			dt.SNS = &snsPublisherAdapter{backend: snsBk}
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
			dt.KinesisStream = &ebKinesisStreamAdapter{backend: kinesisBk}
		}
	}

	if firehoseH, firehoseOk := firehoseReg.(*firehosebackend.Handler); firehoseOk {
		if firehoseBk, bkOk := firehoseH.Backend.(*firehosebackend.InMemoryBackend); bkOk {
			dt.KinesisFirehose = &ebFirehoseAdapter{backend: firehoseBk}
		}
	}

	if ecsH, ecsOk := ecsReg.(*ecsbackend.Handler); ecsOk {
		if ecsBk, bkOk := ecsH.Backend.(*ecsbackend.InMemoryBackend); bkOk {
			dt.ECS = &ebECSTaskRunnerAdapter{backend: ecsBk, handler: ecsH}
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
	done := traceSQSDelivery(ctx, queueARN)
	// Convert SQS ARN to queue name (last segment after ':').
	queueURL := arnToSQSQueueURL(queueARN)
	_, err := a.backend.SendMessage(&sqsbackend.SendMessageInput{
		QueueURL:    queueURL,
		Region:      arnRegion(queueARN),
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
		QueueURL:          arnToSQSQueueURL(queueARN),
		Region:            arnRegion(queueARN),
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
	queueURL := arnToSQSQueueURL(queueARN)
	_, err := a.backend.SendMessage(&sqsbackend.SendMessageInput{
		QueueURL:       queueURL,
		Region:         arnRegion(queueARN),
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
	ctx, streamName := kinesisRefContext(ctx, streamARN)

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

	return a.backend.PutRecord(inRegion(ctx, arnRegion(deliveryStreamARN)), streamName, []byte(data))
}

// ebECSTaskRunnerAdapter adapts the ECS backend to the eventbridge.ECSTaskRunner
// and eventbridge.ECSTaskRunnerWithParams interfaces.
type ebECSTaskRunnerAdapter struct {
	backend *ecsbackend.InMemoryBackend
	handler *ecsbackend.Handler
}

const arnFieldCount = 6

// arnRegion returns the region field of an ARN, or "" when s is not an ARN.
func arnRegion(s string) string {
	parts := strings.SplitN(s, ":", arnFieldCount)
	if len(parts) < arnFieldCount || parts[0] != "arn" {
		return ""
	}

	return parts[3]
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
		if regional, ok := a.handler.BackendFor(arnRegion(clusterARN)).(*ecsbackend.InMemoryBackend); ok {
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

// wireS3Notifications connects the S3 handler to SQS, SNS, Lambda, and EventBridge backends so that
// bucket notification configurations are honoured on PutObject, CopyObject, DeleteObject, and CompleteMultipartUpload.
func wireS3Notifications(s3Reg, sqsReg, snsReg, lambdaReg, ebReg service.Registerable) {
	s3H, ok := s3Reg.(*s3backend.S3Handler)
	if !ok {
		return
	}

	targets := &s3backend.NotificationTargets{}

	if sqsH, sqsOk := sqsReg.(*sqsbackend.Handler); sqsOk {
		if sqsBk, bkOk := sqsH.Backend.(*sqsbackend.InMemoryBackend); bkOk {
			targets.SQSSender = &sqsSenderAdapter{backend: sqsBk}
		}
	}

	if snsH, snsOk := snsReg.(*snsbackend.Handler); snsOk {
		if snsBk, bkOk := snsH.Backend.(*snsbackend.InMemoryBackend); bkOk {
			targets.SNSPublisher = &s3SNSPublisherAdapter{backend: snsBk}
		}
	}

	if lambdaH, lambdaOk := lambdaReg.(*lambdabackend.Handler); lambdaOk {
		if lambdaBk, bkOk := lambdaH.Backend.(*lambdabackend.InMemoryBackend); bkOk {
			targets.LambdaInvoker = lambdaBk
		}
	}

	if ebH, ebOk := ebReg.(*ebbackend.Handler); ebOk {
		if ebBk, bkOk := ebH.Backend.(*ebbackend.InMemoryBackend); bkOk {
			targets.EventBridgePublisher = &s3EventBridgeAdapter{backend: ebBk}
		}
	}

	s3H.SetNotificationDispatcher(
		s3backend.NewNotificationDispatcher(targets, config.DefaultRegion),
	)
}

// s3SNSPublisherAdapter adapts the SNS backend to the s3.SNSPublisher interface.
type s3SNSPublisherAdapter struct {
	backend *snsbackend.InMemoryBackend
}

func (a *s3SNSPublisherAdapter) PublishToTopic(
	ctx context.Context,
	topicARN, message, subject string,
) error {
	_, err := a.backend.PublishContext(ctx, topicARN, message, subject, "", nil)

	return err
}

// wireSESSNS connects the SES backend to SNS so identity notification
// topics (SetIdentityNotificationTopic) and configuration-set event
// destinations (CreateConfigurationSetEventDestination) actually publish
// bounce/complaint/delivery notifications, instead of only being validated
// and stored (gopherstack-y6rv).
func wireSESSNS(sesReg, snsReg service.Registerable) {
	sesH, ok := sesReg.(*sesbackend.Handler)
	if !ok {
		return
	}

	sesBk, sesBkOk := sesH.Backend.(*sesbackend.InMemoryBackend)
	if !sesBkOk {
		return
	}

	snsH, snsOk := snsReg.(*snsbackend.Handler)
	if !snsOk {
		return
	}

	snsBk, snsBkOk := snsH.Backend.(*snsbackend.InMemoryBackend)
	if !snsBkOk {
		return
	}

	sesBk.SetSNSPublisher(&sesSNSPublisherAdapter{backend: snsBk})
}

// wireSESv2SNS connects the SESv2 backend to SNS so configuration-set SNS
// event destinations receive Send and Delivery events on SendEmail.
func wireSESv2SNS(sesReg, snsReg service.Registerable) {
	sesH, ok := sesReg.(*sesv2backend.Handler)
	if !ok {
		return
	}

	sesBk, sesBkOk := sesH.Backend.(*sesv2backend.InMemoryBackend)
	if !sesBkOk {
		return
	}

	snsH, snsOk := snsReg.(*snsbackend.Handler)
	if !snsOk {
		return
	}

	snsBk, snsBkOk := snsH.Backend.(*snsbackend.InMemoryBackend)
	if !snsBkOk {
		return
	}

	sesBk.SetSNSPublisher(&sesSNSPublisherAdapter{backend: snsBk})
}

// sesSNSPublisherAdapter adapts the SNS backend to the ses.SNSPublisher interface.
type sesSNSPublisherAdapter struct {
	backend *snsbackend.InMemoryBackend
}

func (a *sesSNSPublisherAdapter) PublishToTopic(topicARN, message string) error {
	_, err := a.backend.Publish(topicARN, message, "Amazon SES Notification", "", nil)

	return err
}

// wireAWSConfigDelivery connects the AWS Config backend to S3 and SNS so
// DeliverConfigSnapshot actually writes a ConfigSnapshot object and (when a
// delivery channel has an SNS topic) publishes the stream notification,
// instead of generating a snapshot ID and persisting nothing
// (gopherstack-ru0y).
func wireAWSConfigDelivery(cfgReg, s3Reg, snsReg service.Registerable) {
	cfgH, ok := cfgReg.(*awsconfigbackend.Handler)
	if !ok || cfgH.Backend == nil {
		return
	}

	if s3H, s3Ok := s3Reg.(*s3backend.S3Handler); s3Ok {
		cfgH.Backend.SetS3Writer(awsconfigbackend.NewS3WriterIntegration(s3H.Backend))
	}

	if snsH, snsOk := snsReg.(*snsbackend.Handler); snsOk {
		if snsBk, snsBkOk := snsH.Backend.(*snsbackend.InMemoryBackend); snsBkOk {
			cfgH.Backend.SetSNSPublisher(&awsConfigSNSPublisherAdapter{backend: snsBk})
		}
	}
}

// awsConfigSNSPublisherAdapter adapts the SNS backend to the
// awsconfig.SNSPublisher interface.
type awsConfigSNSPublisherAdapter struct {
	backend *snsbackend.InMemoryBackend
}

func (a *awsConfigSNSPublisherAdapter) PublishToTopic(topicARN, message string) error {
	_, err := a.backend.Publish(topicARN, message, "AWS Config Notification", "", nil)

	return err
}

// wireKinesisS3Delivery connects the Kinesis backend to S3 so that records
// put to a stream with an ACTIVE channel are actually buffered and flushed
// to the channel's S3DestinationConfiguration bucket, instead of a channel
// existing as a manageable-but-inert resource (gopherstack-s781r).
// s3backend.InMemoryBackend.PutObject already satisfies
// kinesisbackend.ChannelS3Writer directly, so no adapter is needed (mirrors
// wireFirehoseDelivery's SetS3Backend(s3Bk) call).
func wireKinesisS3Delivery(kinesisReg, s3Reg service.Registerable) {
	kinesisH, ok := kinesisReg.(*kinesisbackend.Handler)
	if !ok {
		return
	}

	kinesisBk, ok := kinesisH.Backend.(*kinesisbackend.InMemoryBackend)
	if !ok {
		return
	}

	s3H, ok := s3Reg.(*s3backend.S3Handler)
	if !ok {
		return
	}

	s3Bk, ok := s3H.Backend.(*s3backend.InMemoryBackend)
	if !ok {
		return
	}

	kinesisBk.SetS3Writer(s3Bk)
}

// s3EventBridgeAdapter adapts the EventBridge backend to the s3.EventBridgePublisher interface.
type s3EventBridgeAdapter struct {
	backend *ebbackend.InMemoryBackend
}

func (a *s3EventBridgeAdapter) PublishS3Event(
	ctx context.Context,
	source, detailType, detail string,
) {
	// Best-effort S3 -> EventBridge forwarding: PublishS3Event has no error
	// channel (s3.EventBridgePublisher is fire-and-forget), so the PutEvents
	// error (added by the Phase 3.3 store conversion) is explicitly discarded.
	_, _ = a.backend.PutEvents(ctx, []ebbackend.EventEntry{
		{Source: source, DetailType: detailType, Detail: detail},
	})
}
