package observability

import (
	"context"

	"github.com/blackbirdworks/gopherstack/pkgs/service"
)

// WireCloudWatchActions wires CloudWatch alarm actions and FIS stop conditions.
func WireCloudWatchActions(byName map[string]service.Registerable) {
	// Wire CloudWatch alarm actions → SNS, Lambda, EC2, and Auto Scaling backends.
	wireCloudWatchAlarmActions(byName["CloudWatch"], byName["SNS"], byName["Lambda"])
	wireCloudWatchInfraActions(
		byName["CloudWatch"], byName["EC2"], byName["Autoscaling"],
	)

	// Wire FIS "aws:cloudwatch:alarm" stop conditions → CloudWatch's
	// alarm-state-change subscription (gopherstack-x842, gopherstack-9939).
	wireFISStopConditions(byName["FIS"], byName["CloudWatch"])
}

// WireCWLogsDelivery wires Lambda, Firehose and ECS to deliver logs to CloudWatch Logs.
func WireCWLogsDelivery(byName map[string]service.Registerable) {
	// Wire CloudWatch Logs → Lambda log delivery.
	wireLambdaCWLogs(byName["Lambda"], byName["CloudWatchLogs"])

	// Wire CloudWatch Logs → Firehose so destinations with
	// CloudWatchLoggingOptions.Enabled deliver failure events to the
	// configured log group/stream, instead of CloudWatchLoggingOptions
	// being validated and stored with no effect.
	wireFirehoseCWLogs(byName["Firehose"], byName["CloudWatchLogs"])

	// Wire CloudWatch Logs → ECS so an awslogs-driver container's log
	// group/stream become discoverable, instead of LogConfiguration being
	// validated, stored, and echoed with no effect (gopherstack-sv5q).
	// Partial: no container output is forwarded yet — ECS's Docker client
	// has no ContainerLogs plumbing.
	wireEcsCWLogs(byName["ECS"], byName["CloudWatchLogs"])
}

// WireCWLogsSubscriptionFilters wires CloudWatch Logs subscription filter delivery to Lambda, Kinesis and Firehose.
func WireCWLogsSubscriptionFilters(ctx context.Context, byName map[string]service.Registerable) {
	// Wire CloudWatch Logs subscription filter delivery to Lambda, Kinesis, and Firehose.
	wireCWLogsSubscriptionFilters(
		ctx,
		byName["CloudWatchLogs"],
		byName["Lambda"],
		byName["Kinesis"],
		byName["Firehose"],
	)
}

// wireCWLogsMetricEmitters wires CloudWatch Logs metric filters to emit CloudWatch metrics.
func wireCWLogsMetricEmitters(byName map[string]service.Registerable) {
	wireCWLogsMetricEmitter(byName["CloudWatchLogs"], byName["CloudWatch"])
	wireCWInsightRuleLogs(byName["CloudWatchLogs"], byName["CloudWatch"])
}

// WireServiceMetrics publishes in-process service metrics to CloudWatch through one bounded async emitter.
func WireServiceMetrics(ctx context.Context, byName map[string]service.Registerable) {
	wireServiceMetrics(ctx, byName)
}

// WireMetrics wires CloudWatch Logs metric emitters, service metrics and RDS auto-pause metrics.
func WireMetrics(ctx context.Context, byName map[string]service.Registerable) {
	wireCWLogsMetricEmitters(byName)
	wireServiceMetrics(ctx, byName)
	wireRDSAutoPauseMetrics(ctx, byName)
}

// WireSQSMetrics wires CloudWatch metric emission into SQS.
func WireSQSMetrics(byName map[string]service.Registerable) {
	// Wire SQS → CloudWatch metric emission for NumberOfMessagesSent/Received/Deleted.
	wireSQSMetrics(byName["SQS"], byName["CloudWatch"])
}

// WireMetricStreams wires CloudWatch metric streams to Firehose.
func WireMetricStreams(byName map[string]service.Registerable) {
	// Wire CloudWatch → Firehose so a PutMetricStream/CreateMetricStream
	// delivery stream actually receives matched metric data instead of
	// accepting the stream and never delivering anything (gopherstack-vjmc).
	wireCloudWatchFirehose(byName["CloudWatch"], byName["Firehose"])
}

// WireRUM wires RUM events to CloudWatch Logs and RUM metrics to CloudWatch.
func WireRUM(byName map[string]service.Registerable) {
	wireRUMCloudWatch(byName)
}
