package observability

import (
	autoscalingbackend "github.com/blackbirdworks/gopherstack/services/autoscaling"
	cwlogsbackend "github.com/blackbirdworks/gopherstack/services/cloudwatchlogs"
	firehosebackend "github.com/blackbirdworks/gopherstack/services/firehose"
	kinesisbackend "github.com/blackbirdworks/gopherstack/services/kinesis"
	lambdabackend "github.com/blackbirdworks/gopherstack/services/lambda"
)

// NewCWLogsAdapter adapts a CloudWatch Logs backend, bound to region, for log delivery.
func NewCWLogsAdapter(backend *cwlogsbackend.InMemoryBackend, region string) *cwLogsAdapter {
	return &cwLogsAdapter{backend: backend, region: region}
}

// NewCWLambdaInvoker adapts a Lambda backend as a CloudWatch alarm action target.
func NewCWLambdaInvoker(backend *lambdabackend.InMemoryBackend) *cwLambdaInvokerAdapter {
	return &cwLambdaInvokerAdapter{backend: backend}
}

// NewCWAutoScaling adapts Auto Scaling as a CloudWatch scaling-policy alarm action target.
func NewCWAutoScaling(
	handler *autoscalingbackend.Handler, backend *autoscalingbackend.InMemoryBackend,
) *cwAutoScalingAdapter {
	return &cwAutoScalingAdapter{handler: handler, backend: backend}
}

// NewCWLogsSubscriptionDeliverer delivers CloudWatch Logs subscription payloads to Lambda, Kinesis and Firehose.
func NewCWLogsSubscriptionDeliverer(
	lambda *lambdabackend.InMemoryBackend,
	kinesis *kinesisbackend.InMemoryBackend,
	firehose *firehosebackend.InMemoryBackend,
) *cwlogsSubscriptionDeliverer {
	return &cwlogsSubscriptionDeliverer{lambda: lambda, kinesis: kinesis, firehose: firehose}
}
