package app

import (
	"context"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsddbstreams "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	ddbstreamstypes "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"

	"github.com/blackbirdworks/gopherstack/internal/wiring/common"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	cwlogsbackend "github.com/blackbirdworks/gopherstack/services/cloudwatchlogs"
	ddbbackend "github.com/blackbirdworks/gopherstack/services/dynamodb"
	ecsbackend "github.com/blackbirdworks/gopherstack/services/ecs"
	ebbackend "github.com/blackbirdworks/gopherstack/services/eventbridge"
	firehosebackend "github.com/blackbirdworks/gopherstack/services/firehose"
	kinesisbackend "github.com/blackbirdworks/gopherstack/services/kinesis"
	lambdabackend "github.com/blackbirdworks/gopherstack/services/lambda"
	pipesbackend "github.com/blackbirdworks/gopherstack/services/pipes"
	s3backend "github.com/blackbirdworks/gopherstack/services/s3"
	s3vectorsbackend "github.com/blackbirdworks/gopherstack/services/s3vectors"
	sagemakerbackend "github.com/blackbirdworks/gopherstack/services/sagemaker"
	schedulerbackend "github.com/blackbirdworks/gopherstack/services/scheduler"
	snsbackend "github.com/blackbirdworks/gopherstack/services/sns"
	sqsbackend "github.com/blackbirdworks/gopherstack/services/sqs"
	sfnbackend "github.com/blackbirdworks/gopherstack/services/stepfunctions"
)

// wireSchedulerRunner configures the Scheduler runner with Lambda, SQS, SNS, and StepFunctions
// target invokers so that schedule expressions actually fire their targets.
func wireSchedulerRunner(
	schedReg, lambdaReg, sqsReg, snsReg, sfnReg, ebReg, kinesisReg, sagemakerReg, ecsReg service.Registerable,
) {
	schedH, ok := schedReg.(*schedulerbackend.Handler)
	if !ok {
		return
	}

	runner := schedH.GetRunner()
	wireSchedulerMessaging(runner, lambdaReg, sqsReg, snsReg)
	wireSchedulerWorkflow(runner, sfnReg, ebReg, kinesisReg)
	wireSchedulerCompute(runner, sagemakerReg, ecsReg)
}

func wireSchedulerMessaging(
	runner *schedulerbackend.Runner,
	lambdaReg, sqsReg, snsReg service.Registerable,
) {
	if lambdaH, ok := lambdaReg.(*lambdabackend.Handler); ok {
		if lambdaBk, ok2 := lambdaH.Backend.(*lambdabackend.InMemoryBackend); ok2 {
			runner.SetLambdaInvoker(&schedulerLambdaAdapter{backend: lambdaBk})
		}
	}

	if sqsH, ok := sqsReg.(*sqsbackend.Handler); ok {
		if sqsBk, ok2 := sqsH.Backend.(*sqsbackend.InMemoryBackend); ok2 {
			adapter := &sqsSenderAdapter{backend: sqsBk}
			runner.SetSQSSender(adapter)
			runner.SetSQSFIFOSender(adapter)
		}
	}

	if snsH, ok := snsReg.(*snsbackend.Handler); ok {
		if snsBk, ok2 := snsH.Backend.(*snsbackend.InMemoryBackend); ok2 {
			runner.SetSNSPublisher(&snsPublisherAdapter{backend: snsBk})
		}
	}
}

func wireSchedulerWorkflow(
	runner *schedulerbackend.Runner,
	sfnReg, ebReg, kinesisReg service.Registerable,
) {
	if sfnH, ok := sfnReg.(*sfnbackend.Handler); ok {
		if sfnBk, ok2 := sfnH.Backend.(*sfnbackend.InMemoryBackend); ok2 {
			runner.SetStepFunctionsStarter(&sfnStarterAdapter{backend: sfnBk})
		}
	}

	if ebH, ok := ebReg.(*ebbackend.Handler); ok {
		if ebBk, ok2 := ebH.Backend.(*ebbackend.InMemoryBackend); ok2 {
			runner.SetEventBusPutter(&schedEventBusAdapter{backend: ebBk})
		}
	}

	if kinesisH, ok := kinesisReg.(*kinesisbackend.Handler); ok {
		if kinesisBk, ok2 := kinesisH.Backend.(*kinesisbackend.InMemoryBackend); ok2 {
			runner.SetKinesisRecordPutter(&schedKinesisAdapter{backend: kinesisBk})
		}
	}
}

func wireSchedulerCompute(
	runner *schedulerbackend.Runner,
	sagemakerReg, ecsReg service.Registerable,
) {
	if sagemakerH, ok := sagemakerReg.(*sagemakerbackend.Handler); ok {
		if sagemakerBk := sagemakerH.Backend; sagemakerBk != nil {
			runner.SetSageMakerPipelineStarter(&schedSageMakerAdapter{backend: sagemakerBk})
		}
	}

	if ecsH, ok := ecsReg.(*ecsbackend.Handler); ok {
		if ecsBk, ok2 := ecsH.Backend.(*ecsbackend.InMemoryBackend); ok2 {
			runner.SetECSTaskRunner(&schedECSAdapter{handler: ecsH, home: ecsBk})
		}
	}
}

// schedulerLambdaAdapter adapts the Lambda backend to the scheduler.LambdaInvoker interface.
type schedulerLambdaAdapter struct {
	backend *lambdabackend.InMemoryBackend
}

func (a *schedulerLambdaAdapter) InvokeFunction(
	ctx context.Context,
	name, invocationType string,
	payload []byte,
) ([]byte, int, error) {
	return a.backend.InvokeFunction(ctx, name, invocationType, payload)
}

// sfnStarterAdapter adapts the StepFunctions backend to the scheduler.StepFunctionsStarter interface.
type sfnStarterAdapter struct {
	backend *sfnbackend.InMemoryBackend
}

func (a *sfnStarterAdapter) StartExecution(stateMachineARN, name, input string) error {
	_, err := a.backend.StartExecution(stateMachineARN, name, input)

	return err
}

// wirePipesRunner configures the Pipes runner with every source reader (SQS,
// Kinesis, DynamoDB Streams) and every target/DLQ invoker (Lambda,
// StepFunctions, SNS, SQS, Kinesis, EventBridge, CloudWatch Logs, Firehose)
// backed by real service backends, so a RUNNING pipe actually polls its
// source and delivers to its target instead of silently stranding messages
// behind ErrTargetInvokerUnwired. MSK, self-managed Kafka, RabbitMQ, and
// ActiveMQ sources are intentionally left unwired: gopherstack has no
// in-process Kafka-wire-protocol or AMQP/OpenWire broker to poll (see
// services/pipes/PARITY.md and runner.go's pollPipe doc comment).
func wirePipesRunner(
	pipesReg, sqsReg, lambdaReg, sfnReg, snsReg, kinesisReg, ebReg, cwlogsReg, firehoseReg, ddbReg service.Registerable,
) {
	pipesH, ok := pipesReg.(*pipesbackend.Handler)
	if !ok {
		return
	}

	runner := pipesH.GetRunner()

	wirePipesSources(runner, sqsReg, kinesisReg, ddbReg)
	wirePipesInvokers(runner, lambdaReg, sfnReg)
	wirePipesTargets(runner, snsReg, sqsReg, kinesisReg, ebReg, cwlogsReg, firehoseReg)
}

// wirePipesSources wires every pipe source reader backed by a real in-repo
// backend: SQS, Kinesis, and DynamoDB Streams.
func wirePipesSources(runner *pipesbackend.Runner, sqsReg, kinesisReg, ddbReg service.Registerable) {
	if sqsH, sqsOk := sqsReg.(*sqsbackend.Handler); sqsOk {
		if sqsBk, bkOk := sqsH.Backend.(*sqsbackend.InMemoryBackend); bkOk {
			runner.SetSQSReader(&pipesSQSReaderAdapter{backend: sqsBk})
		}
	}

	if kinesisH, kinesisOk := kinesisReg.(*kinesisbackend.Handler); kinesisOk {
		if kinesisBk, bkOk := kinesisH.Backend.(*kinesisbackend.InMemoryBackend); bkOk {
			runner.SetKinesisReader(&pipesKinesisReaderAdapter{backend: kinesisBk})
		}
	}

	if ddbH, ddbOk := ddbReg.(*ddbbackend.DynamoDBHandler); ddbOk {
		if ddbBk, bkOk := ddbH.Backend.(*ddbbackend.InMemoryDB); bkOk {
			runner.SetDynamoDBStreamsReader(&pipesDDBStreamsReaderAdapter{backend: ddbBk})
		}
	}
}

// wirePipesInvokers wires the enrichment/target invokers that call into
// another service's function/execution runtime (Lambda, StepFunctions).
func wirePipesInvokers(runner *pipesbackend.Runner, lambdaReg, sfnReg service.Registerable) {
	if lambdaH, lambdaOk := lambdaReg.(*lambdabackend.Handler); lambdaOk {
		if lambdaBk, bk2Ok := lambdaH.Backend.(*lambdabackend.InMemoryBackend); bk2Ok {
			runner.SetLambdaInvoker(&schedulerLambdaAdapter{backend: lambdaBk})
		}
	}

	if sfnH, sfnOk := sfnReg.(*sfnbackend.Handler); sfnOk {
		if sfnBk, bkOk := sfnH.Backend.(*sfnbackend.InMemoryBackend); bkOk {
			runner.SetStepFunctionsStarter(&pipesSFNStarterAdapter{backend: sfnBk})
		}
	}
}

// wirePipesTargets wires every direct-delivery pipe target (SNS, SQS, Kinesis,
// EventBridge, CloudWatch Logs, Firehose). SNS and SQS double as the two
// supported dead-letter-queue target types (handlePipeFailure/sendToDLQ).
func wirePipesTargets(
	runner *pipesbackend.Runner,
	snsReg, sqsReg, kinesisReg, ebReg, cwlogsReg, firehoseReg service.Registerable,
) {
	if snsH, snsOk := snsReg.(*snsbackend.Handler); snsOk {
		if snsBk, bkOk := snsH.Backend.(*snsbackend.InMemoryBackend); bkOk {
			runner.SetSNSPublisher(&pipesSNSPublisherAdapter{backend: snsBk})
		}
	}

	if sqsH, sqsOk := sqsReg.(*sqsbackend.Handler); sqsOk {
		if sqsBk, bkOk := sqsH.Backend.(*sqsbackend.InMemoryBackend); bkOk {
			runner.SetSQSSender(&pipesSQSSenderAdapter{backend: sqsBk})
		}
	}

	if kinesisH, kinesisOk := kinesisReg.(*kinesisbackend.Handler); kinesisOk {
		if kinesisBk, bkOk := kinesisH.Backend.(*kinesisbackend.InMemoryBackend); bkOk {
			runner.SetKinesisPutter(&pipesKinesisPutterAdapter{backend: kinesisBk})
		}
	}

	if ebH, ebOk := ebReg.(*ebbackend.Handler); ebOk {
		if ebBk, bkOk := ebH.Backend.(*ebbackend.InMemoryBackend); bkOk {
			runner.SetEventBridgePutter(&pipesEventBridgePutterAdapter{backend: ebBk})
		}
	}

	if cwlogsH, cwlogsOk := cwlogsReg.(*cwlogsbackend.Handler); cwlogsOk {
		if cwlogsBk, bkOk := cwlogsH.Backend.(*cwlogsbackend.InMemoryBackend); bkOk {
			runner.SetCloudWatchLogsPutter(&pipesCloudWatchLogsPutterAdapter{backend: cwlogsBk})
		}
	}

	if firehoseH, firehoseOk := firehoseReg.(*firehosebackend.Handler); firehoseOk {
		if firehoseBk, bkOk := firehoseH.Backend.(*firehosebackend.InMemoryBackend); bkOk {
			runner.SetFirehosePutter(&pipesFirehosePutterAdapter{backend: firehoseBk})
		}
	}
}

// pipesSQSReaderAdapter adapts the SQS InMemoryBackend to the pipes.PipeSQSReader interface.
type pipesSQSReaderAdapter struct {
	backend *sqsbackend.InMemoryBackend
}

func (a *pipesSQSReaderAdapter) ReceivePipeMessages(
	queueARN string,
	maxMessages int,
) ([]*pipesbackend.SQSMessage, error) {
	out, err := a.backend.ReceiveMessage(&sqsbackend.ReceiveMessageInput{
		QueueURL:            arnToSQSQueueURL(queueARN),
		Region:              common.ARNRegion(queueARN),
		MaxNumberOfMessages: maxMessages,
		VisibilityTimeout:   sqsbackend.NoVisibilityTimeout,
	})
	if err != nil {
		return nil, err
	}

	result := make([]*pipesbackend.SQSMessage, len(out.Messages))
	for i, m := range out.Messages {
		result[i] = &pipesbackend.SQSMessage{
			MessageID:     m.MessageID,
			ReceiptHandle: m.ReceiptHandle,
			Body:          m.Body,
			Attributes:    m.Attributes,
			MD5OfBody:     m.MD5OfBody,
		}
	}

	return result, nil
}

func (a *pipesSQSReaderAdapter) DeletePipeMessages(queueARN string, receiptHandles []string) error {
	for _, rh := range receiptHandles {
		err := a.backend.DeleteMessage(&sqsbackend.DeleteMessageInput{
			QueueURL: arnToSQSQueueURL(queueARN), Region: common.ARNRegion(queueARN), ReceiptHandle: rh,
		})
		if err != nil {
			return err
		}
	}

	return nil
}

// pipesSFNStarterAdapter adapts the StepFunctions InMemoryBackend to the pipes.PipeStepFunctionsStarter interface.
type pipesSFNStarterAdapter struct {
	backend *sfnbackend.InMemoryBackend
}

func (a *pipesSFNStarterAdapter) StartExecution(stateMachineARN, name, input string) error {
	_, err := a.backend.StartExecution(stateMachineARN, name, input)

	return err
}

// pipesKinesisReaderAdapter adapts the Kinesis backend to the pipes.PipeKinesisReader
// source interface, mirroring kinesisReaderAdapter (Lambda's Kinesis ESM reader) but
// returning pipesbackend's own record type.
type pipesKinesisReaderAdapter struct {
	backend *kinesisbackend.InMemoryBackend
}

func (a *pipesKinesisReaderAdapter) GetShardIDs(streamRef string) ([]string, error) {
	ctx, streamName := kinesisRefContext(context.Background(), streamRef)

	out, err := a.backend.DescribeStream(ctx, &kinesisbackend.DescribeStreamInput{StreamName: streamName})
	if err != nil {
		return nil, err
	}

	ids := make([]string, len(out.Shards))
	for i, s := range out.Shards {
		ids[i] = s.ShardID
	}

	return ids, nil
}

func (a *pipesKinesisReaderAdapter) KinesisShardParents(streamRef string) (map[string][]string, error) {
	ctx, streamName := kinesisRefContext(context.Background(), streamRef)

	return kinesisShardParents(ctx, a.backend, streamName)
}

func (a *pipesKinesisReaderAdapter) GetShardIterator(
	streamRef, shardID, iteratorType, startingSeqNum string,
) (string, error) {
	ctx, streamName := kinesisRefContext(context.Background(), streamRef)

	out, err := a.backend.GetShardIterator(ctx, &kinesisbackend.GetShardIteratorInput{
		StreamName:             streamName,
		ShardID:                shardID,
		ShardIteratorType:      iteratorType,
		StartingSequenceNumber: startingSeqNum,
	})
	if err != nil {
		return "", err
	}

	return out.ShardIterator, nil
}

func (a *pipesKinesisReaderAdapter) GetRecords(
	iteratorToken string,
	limit int,
) ([]pipesbackend.KinesisRecord, string, error) {
	out, err := a.backend.GetRecords(context.Background(), &kinesisbackend.GetRecordsInput{
		ShardIterator: iteratorToken,
		Limit:         limit,
	})
	if err != nil {
		return nil, "", err
	}

	records := make([]pipesbackend.KinesisRecord, len(out.Records))
	for i, r := range out.Records {
		records[i] = pipesbackend.KinesisRecord{
			PartitionKey:   r.PartitionKey,
			SequenceNumber: r.SequenceNumber,
			Data:           r.Data,
			ArrivalTime:    r.ApproximateArrivalTimestamp,
		}
	}

	return records, out.NextShardIterator, nil
}

// pipesDDBStreamsReaderAdapter adapts the DynamoDB InMemoryDB to the
// pipes.PipeDynamoDBStreamsReader source interface, mirroring
// ddbStreamsReaderAdapter (Lambda's DynamoDB Streams ESM reader) but returning
// pipesbackend's own record type.
type pipesDDBStreamsReaderAdapter struct {
	backend *ddbbackend.InMemoryDB
}

func (a *pipesDDBStreamsReaderAdapter) DescribeStreamShards(streamARN string) ([]string, error) {
	out, err := a.backend.DescribeStream(
		context.Background(),
		&awsddbstreams.DescribeStreamInput{StreamArn: aws.String(streamARN)},
	)
	if err != nil {
		return nil, err
	}

	if out.StreamDescription == nil {
		return nil, nil
	}

	shardIDs := make([]string, 0, len(out.StreamDescription.Shards))
	for _, s := range out.StreamDescription.Shards {
		if s.ShardId != nil {
			shardIDs = append(shardIDs, *s.ShardId)
		}
	}

	return shardIDs, nil
}

func (a *pipesDDBStreamsReaderAdapter) StreamShardParents(streamARN string) (map[string]string, error) {
	return (&ddbStreamsReaderAdapter{backend: a.backend}).StreamShardParents(streamARN)
}

func (a *pipesDDBStreamsReaderAdapter) GetStreamShardIterator(
	streamARN, shardID, iteratorType string,
) (string, error) {
	out, err := a.backend.GetShardIterator(
		context.Background(),
		&awsddbstreams.GetShardIteratorInput{
			StreamArn:         aws.String(streamARN),
			ShardId:           aws.String(shardID),
			ShardIteratorType: ddbstreamstypes.ShardIteratorType(iteratorType),
		},
	)
	if err != nil {
		return "", err
	}

	return aws.ToString(out.ShardIterator), nil
}

func (a *pipesDDBStreamsReaderAdapter) GetStreamRecords(
	iteratorToken string,
	limit int,
) ([]pipesbackend.DynamoDBStreamRecord, string, error) {
	// Clamp limit to a valid int32 range, mirroring ddbStreamsReaderAdapter.GetStreamRecords.
	const maxStreamRecordsLimit = math.MaxInt32

	lim := int32(math.MaxInt32)
	if limit > 0 && limit <= maxStreamRecordsLimit {
		lim = int32(limit)
	}

	out, err := a.backend.GetRecords(context.Background(), &awsddbstreams.GetRecordsInput{
		ShardIterator: aws.String(iteratorToken),
		Limit:         &lim,
	})
	if err != nil {
		return nil, "", err
	}

	records := make([]pipesbackend.DynamoDBStreamRecord, 0, len(out.Records))

	for _, r := range out.Records {
		rec := pipesbackend.DynamoDBStreamRecord{
			EventID:   aws.ToString(r.EventID),
			EventName: string(r.EventName),
		}

		populatePipesDDBStreamRecord(&rec, r.Dynamodb)
		records = append(records, rec)
	}

	return records, aws.ToString(out.NextShardIterator), nil
}

// populatePipesDDBStreamRecord fills in the DynamoDB-specific fields of a
// pipesbackend.DynamoDBStreamRecord from the SDK StreamRecord payload. Mirrors
// populateDDBStreamRecord (Lambda's equivalent) field-for-field.
func populatePipesDDBStreamRecord(
	rec *pipesbackend.DynamoDBStreamRecord,
	ddb *ddbstreamstypes.StreamRecord,
) {
	if ddb == nil {
		return
	}

	rec.SequenceNumber = aws.ToString(ddb.SequenceNumber)
	rec.StreamViewType = string(ddb.StreamViewType)

	if ddb.SizeBytes != nil {
		rec.SizeBytes = *ddb.SizeBytes
	}

	if ddb.ApproximateCreationDateTime != nil {
		rec.ApproximateCreationDateTime = float64(ddb.ApproximateCreationDateTime.Unix())
	}

	if ddb.NewImage != nil {
		rec.NewImage = sdkDDBStreamItemToWire(ddb.NewImage)
	}

	if ddb.OldImage != nil {
		rec.OldImage = sdkDDBStreamItemToWire(ddb.OldImage)
	}

	if ddb.Keys != nil {
		rec.Keys = sdkDDBStreamItemToWire(ddb.Keys)
	}
}

// pipesSNSPublisherAdapter adapts the SNS backend to the pipes.SNSPublisher
// target/DLQ interface.
type pipesSNSPublisherAdapter struct {
	backend *snsbackend.InMemoryBackend
}

func (a *pipesSNSPublisherAdapter) PublishMessage(_ context.Context, topicARN, message string) error {
	_, err := a.backend.Publish(topicARN, message, "", "", nil)

	return err
}

// pipesSQSSenderAdapter adapts the SQS backend to the pipes.SQSSender
// target/DLQ interface.
type pipesSQSSenderAdapter struct {
	backend *sqsbackend.InMemoryBackend
}

func (a *pipesSQSSenderAdapter) SendMessage(
	_ context.Context,
	queueARN, body, groupID, dedupID string,
) error {
	url := arnToSQSQueueURL(queueARN)
	_, err := a.backend.SendMessage(&sqsbackend.SendMessageInput{
		QueueURL:               url,
		Region:                 common.ARNRegion(queueARN),
		MessageBody:            body,
		MessageGroupID:         groupID,
		MessageDeduplicationID: dedupID,
	})

	return err
}

// pipesKinesisPutterAdapter adapts the Kinesis backend to the
// pipes.PipeKinesisPutter target interface.
type pipesKinesisPutterAdapter struct {
	backend *kinesisbackend.InMemoryBackend
}

func (a *pipesKinesisPutterAdapter) PutRecord(ctx context.Context, streamARN, partitionKey string, data []byte) error {
	ctx, streamName := kinesisRefContext(ctx, streamARN)

	_, err := a.backend.PutRecord(ctx, &kinesisbackend.PutRecordInput{
		StreamName:   streamName,
		PartitionKey: partitionKey,
		Data:         data,
	})

	return err
}

// pipesEventBridgePutterAdapter adapts the EventBridge backend to the
// pipes.PipeEventBridgePutter target interface.
type pipesEventBridgePutterAdapter struct {
	backend *ebbackend.InMemoryBackend
}

func (a *pipesEventBridgePutterAdapter) PutEvents(
	ctx context.Context,
	eventBusARN string,
	events []map[string]any,
) error {
	// Convert event bus ARN to bus name (last segment after '/').
	parts := strings.Split(eventBusARN, "/")
	busName := parts[len(parts)-1]
	ctx = inRegion(ctx, common.ARNRegion(eventBusARN))

	entries := make([]ebbackend.EventEntry, 0, len(events))

	for _, e := range events {
		entry := ebbackend.EventEntry{EventBusName: busName}
		if v, ok := e["Source"].(string); ok {
			entry.Source = v
		}
		if v, ok := e["DetailType"].(string); ok {
			entry.DetailType = v
		}
		if v, ok := e["Detail"].(string); ok {
			entry.Detail = v
		}

		entries = append(entries, entry)
	}

	_, err := a.backend.PutEvents(ctx, entries)

	return err
}

// pipesCloudWatchLogsPutterAdapter adapts the CloudWatch Logs backend to the
// pipes.PipeCloudWatchLogsPutter target interface.
type pipesCloudWatchLogsPutterAdapter struct {
	backend *cwlogsbackend.InMemoryBackend
}

func (a *pipesCloudWatchLogsPutterAdapter) PutLogEvents(
	ctx context.Context,
	logGroupARN, logStreamName string,
	messages []string,
) error {
	groupName := logGroupNameFromLogsARN(logGroupARN)
	ctx = inRegion(ctx, common.ARNRegion(logGroupARN))
	now := time.Now().UnixMilli()

	events := make([]cwlogsbackend.InputLogEvent, len(messages))
	for i, msg := range messages {
		events[i] = cwlogsbackend.InputLogEvent{Message: msg, Timestamp: now}
	}

	_, err := a.backend.PutLogEvents(ctx, groupName, logStreamName, "", events)

	return err
}

// logGroupNameFromLogsARN converts a CloudWatch Logs log group identifier to a
// log group name. Log group identifiers may be ARNs
// (arn:...:log-group:<name>[:*]); in that case the name is extracted and any
// trailing ":*" wildcard suffix (the form other AWS services commonly specify
// a log group ARN target in) is stripped. Non-ARN identifiers are returned
// unchanged.
func logGroupNameFromLogsARN(id string) string {
	const marker = ":log-group:"

	_, after, ok := strings.CutLast(id, marker)
	if !ok {
		return id
	}

	return strings.TrimSuffix(after, ":*")
}

// pipesFirehosePutterAdapter adapts the Firehose backend to the
// pipes.PipeFirehosePutter target interface.
type pipesFirehosePutterAdapter struct {
	backend *firehosebackend.InMemoryBackend
}

func (a *pipesFirehosePutterAdapter) PutRecord(ctx context.Context, deliveryStreamARN string, data []byte) error {
	// Convert Firehose delivery stream ARN to stream name (last segment after '/').
	parts := strings.Split(deliveryStreamARN, "/")
	streamName := parts[len(parts)-1]

	return a.backend.PutRecord(inRegion(ctx, common.ARNRegion(deliveryStreamARN)), streamName, data)
}

type s3VectorsLogTargets struct{ s3 *s3backend.InMemoryBackend }

func (l s3VectorsLogTargets) CheckLogTarget(bucket, region string) error {
	got := l.s3.BucketRegion(bucket)
	if got == "" {
		return fmt.Errorf("%w: target bucket %q does not exist", s3vectorsbackend.ErrLogTargetInvalid, bucket)
	}

	if got != region {
		return fmt.Errorf(
			"%w: target bucket %q is not in Region %s",
			s3vectorsbackend.ErrLogTargetInvalid,
			bucket,
			region,
		)
	}

	ctx := context.Background()

	if enc, err := l.s3.GetBucketEncryption(ctx, bucket); err == nil && strings.Contains(enc, "aws:kms") {
		return fmt.Errorf(
			"%w: target bucket %q uses KMS default encryption",
			s3vectorsbackend.ErrLogTargetInvalid,
			bucket,
		)
	}

	if lock, err := l.s3.GetObjectLockConfiguration(ctx, bucket); err == nil && strings.Contains(lock, ">Enabled<") {
		return fmt.Errorf("%w: target bucket %q has Object Lock enabled", s3vectorsbackend.ErrLogTargetInvalid, bucket)
	}

	return nil
}

func wireS3VectorsLogTargets(vecReg, s3Reg service.Registerable) {
	vecH, ok := vecReg.(*s3vectorsbackend.Handler)
	if !ok {
		return
	}

	s3H, ok := s3Reg.(*s3backend.S3Handler)
	if !ok {
		return
	}

	if s3Bk, bkOk := s3H.Backend.(*s3backend.InMemoryBackend); bkOk {
		vecH.Backend.SetLogTargetChecker(s3VectorsLogTargets{s3: s3Bk})
	}
}
