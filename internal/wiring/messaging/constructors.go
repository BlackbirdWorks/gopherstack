package messaging

import (
	cwlogsbackend "github.com/blackbirdworks/gopherstack/services/cloudwatchlogs"
	ddbbackend "github.com/blackbirdworks/gopherstack/services/dynamodb"
	ecsbackend "github.com/blackbirdworks/gopherstack/services/ecs"
	ebbackend "github.com/blackbirdworks/gopherstack/services/eventbridge"
	kinesisbackend "github.com/blackbirdworks/gopherstack/services/kinesis"
	lambdabackend "github.com/blackbirdworks/gopherstack/services/lambda"
	sagemakerbackend "github.com/blackbirdworks/gopherstack/services/sagemaker"
	snsbackend "github.com/blackbirdworks/gopherstack/services/sns"
	sqsbackend "github.com/blackbirdworks/gopherstack/services/sqs"
)

// NewSQSSender adapts an SQS backend for EventBridge, Scheduler, SNS, API Gateway and S3 delivery.
func NewSQSSender(backend *sqsbackend.InMemoryBackend) *sqsSenderAdapter {
	return &sqsSenderAdapter{backend: backend}
}

// NewSNSPublisher adapts an SNS backend for EventBridge, Scheduler and API Gateway delivery.
func NewSNSPublisher(backend *snsbackend.InMemoryBackend) *snsPublisherAdapter {
	return &snsPublisherAdapter{backend: backend}
}

// NewEventBridgeKinesisTarget adapts a Kinesis backend as an EventBridge Kinesis target.
func NewEventBridgeKinesisTarget(backend *kinesisbackend.InMemoryBackend) *ebKinesisStreamAdapter {
	return &ebKinesisStreamAdapter{backend: backend}
}

// NewEventBridgeECSTarget adapts ECS as an EventBridge task target.
func NewEventBridgeECSTarget(backend *ecsbackend.InMemoryBackend, handler *ecsbackend.Handler) *ebECSTaskRunnerAdapter {
	return &ebECSTaskRunnerAdapter{backend: backend, handler: handler}
}

// NewSchedulerLambdaTarget adapts a Lambda backend as a Scheduler Lambda target.
func NewSchedulerLambdaTarget(backend *lambdabackend.InMemoryBackend) *schedulerLambdaAdapter {
	return &schedulerLambdaAdapter{backend: backend}
}

// NewSchedulerEventBusTarget adapts EventBridge as a Scheduler event bus target.
func NewSchedulerEventBusTarget(backend *ebbackend.InMemoryBackend) *schedEventBusAdapter {
	return &schedEventBusAdapter{backend: backend}
}

// NewSchedulerKinesisTarget adapts Kinesis as a Scheduler stream target.
func NewSchedulerKinesisTarget(backend *kinesisbackend.InMemoryBackend) *schedKinesisAdapter {
	return &schedKinesisAdapter{backend: backend}
}

// NewSchedulerSageMakerTarget adapts SageMaker as a Scheduler pipeline target.
func NewSchedulerSageMakerTarget(backend *sagemakerbackend.InMemoryBackend) *schedSageMakerAdapter {
	return &schedSageMakerAdapter{backend: backend}
}

// NewSchedulerECSTarget adapts ECS as a Scheduler task target.
func NewSchedulerECSTarget(handler *ecsbackend.Handler, home *ecsbackend.InMemoryBackend) *schedECSAdapter {
	return &schedECSAdapter{handler: handler, home: home}
}

// NewPipesSQSSender adapts an SQS backend as a Pipes SQS target.
func NewPipesSQSSender(backend *sqsbackend.InMemoryBackend) *pipesSQSSenderAdapter {
	return &pipesSQSSenderAdapter{backend: backend}
}

// NewPipesSQSReader adapts an SQS backend as a Pipes SQS source.
func NewPipesSQSReader(backend *sqsbackend.InMemoryBackend) *pipesSQSReaderAdapter {
	return &pipesSQSReaderAdapter{backend: backend}
}

// NewPipesKinesisReader adapts a Kinesis backend as a Pipes stream source.
func NewPipesKinesisReader(backend *kinesisbackend.InMemoryBackend) *pipesKinesisReaderAdapter {
	return &pipesKinesisReaderAdapter{backend: backend}
}

// NewPipesKinesisPutter adapts a Kinesis backend as a Pipes stream target.
func NewPipesKinesisPutter(backend *kinesisbackend.InMemoryBackend) *pipesKinesisPutterAdapter {
	return &pipesKinesisPutterAdapter{backend: backend}
}

// NewPipesEventBridgePutter adapts EventBridge as a Pipes event bus target.
func NewPipesEventBridgePutter(backend *ebbackend.InMemoryBackend) *pipesEventBridgePutterAdapter {
	return &pipesEventBridgePutterAdapter{backend: backend}
}

// NewPipesCloudWatchLogsPutter adapts CloudWatch Logs as a Pipes log target.
func NewPipesCloudWatchLogsPutter(backend *cwlogsbackend.InMemoryBackend) *pipesCloudWatchLogsPutterAdapter {
	return &pipesCloudWatchLogsPutterAdapter{backend: backend}
}

// NewPipesDDBStreamsReader adapts DynamoDB Streams as a Pipes source.
func NewPipesDDBStreamsReader(backend *ddbbackend.InMemoryDB) *pipesDDBStreamsReaderAdapter {
	return &pipesDDBStreamsReaderAdapter{backend: backend}
}
