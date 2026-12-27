package messaging

import "github.com/blackbirdworks/gopherstack/pkgs/service"

// WireSNSDelivery wires SNS subscription delivery to SQS, Lambda and Firehose.
func WireSNSDelivery(byName map[string]service.Registerable) {
	wireSNSToSQS(byName["SNS"], byName["SQS"])
	wireSNSToLambdaFirehose(byName["SNS"], byName["Lambda"], byName["Firehose"], byName["SQS"])
}

// WireEventBridgeTargets wires EventBridge rule target delivery.
func WireEventBridgeTargets(byName map[string]service.Registerable) {
	wireEventBridgeDelivery(
		byName["EventBridge"],
		byName["Lambda"],
		byName["SQS"],
		byName["SNS"],
		byName["Kinesis"],
		byName["Firehose"],
		byName["ECS"],
		byName["StepFunctions"],
		byName["CloudWatchLogs"],
	)
	wireEventBridgeJobTargets(byName)
	wireHTTPTargets(byName)
}

// WireSchedulerAndPipes wires the Scheduler and Pipes runners to the backends they can target.
func WireSchedulerAndPipes(byName map[string]service.Registerable) {
	wireSchedulerRunner(
		byName["Scheduler"],
		byName["Lambda"],
		byName["SQS"],
		byName["SNS"],
		byName["StepFunctions"],
		byName["EventBridge"],
		byName["Kinesis"],
		byName["SageMaker"],
		byName["ECS"],
	)
	wirePipesRunner(
		byName["Pipes"],
		byName["SQS"],
		byName["Lambda"],
		byName["StepFunctions"],
		byName["SNS"],
		byName["Kinesis"],
		byName["EventBridge"],
		byName["CloudWatchLogs"],
		byName["Firehose"],
		byName["DynamoDB"],
	)
	wirePipesJobTargets(byName)
	wireSchedulerDeliveryTargets(byName)
}
