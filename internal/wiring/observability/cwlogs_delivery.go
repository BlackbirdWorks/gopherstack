package observability

import (
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	cwlogsbackend "github.com/blackbirdworks/gopherstack/services/cloudwatchlogs"
	ecsbackend "github.com/blackbirdworks/gopherstack/services/ecs"
	firehosebackend "github.com/blackbirdworks/gopherstack/services/firehose"
	lambdabackend "github.com/blackbirdworks/gopherstack/services/lambda"
)

// wireLambdaCWLogs connects the Lambda backend to CloudWatch Logs so that
// function invocations produce log entries in /aws/lambda/{function-name}.
func wireLambdaCWLogs(lambdaReg, cwlogsReg service.Registerable) {
	lambdaH, ok := lambdaReg.(*lambdabackend.Handler)
	if !ok {
		return
	}

	lambdaBk, bkOk := lambdaH.Backend.(*lambdabackend.InMemoryBackend)
	if !bkOk {
		return
	}

	if cwlogsH, cwlogsOk := cwlogsReg.(*cwlogsbackend.Handler); cwlogsOk {
		if cwlogsBk, cwBkOk := cwlogsH.Backend.(*cwlogsbackend.InMemoryBackend); cwBkOk {
			lambdaBk.SetCWLogsBackend(&cwLogsAdapter{backend: cwlogsBk})
		}
	}
}

// wireFirehoseCWLogs connects the Firehose backend to CloudWatch Logs so destinations with
// CloudWatchLoggingOptions.Enabled actually deliver delivery-failure events to the
// configured log group/stream, instead of only logging locally. cwLogsAdapter already
// matches firehose.CWLogsBackend's shape (identical to lambda.CWLogsBackend), so it is
// reused rather than defining a second adapter type.
func wireFirehoseCWLogs(firehoseReg, cwlogsReg service.Registerable) {
	firehoseH, ok := firehoseReg.(*firehosebackend.Handler)
	if !ok {
		return
	}

	firehoseBk, bkOk := firehoseH.Backend.(*firehosebackend.InMemoryBackend)
	if !bkOk {
		return
	}

	if cwlogsH, cwlogsOk := cwlogsReg.(*cwlogsbackend.Handler); cwlogsOk {
		if cwlogsBk, cwBkOk := cwlogsH.Backend.(*cwlogsbackend.InMemoryBackend); cwBkOk {
			firehoseBk.SetCWLogsBackend(&cwLogsAdapter{backend: cwlogsBk})
		}
	}
}

// wireEcsCWLogs connects the ECS backend to CloudWatch Logs so an
// awslogs-driver container's log group/stream are created and discoverable
// when its task starts (gopherstack-sv5q). cwLogsAdapter already matches
// ecs.CWLogsBackend's shape, so it is reused rather than defining a new one.
func wireEcsCWLogs(ecsReg, cwlogsReg service.Registerable) {
	ecsH, ok := ecsReg.(*ecsbackend.Handler)
	if !ok {
		return
	}

	ecsBk, bkOk := ecsH.Backend.(*ecsbackend.InMemoryBackend)
	if !bkOk {
		return
	}

	if cwlogsH, cwlogsOk := cwlogsReg.(*cwlogsbackend.Handler); cwlogsOk {
		if cwlogsBk, cwBkOk := cwlogsH.Backend.(*cwlogsbackend.InMemoryBackend); cwBkOk {
			ecsBk.SetCWLogsBackend(&cwLogsAdapter{backend: cwlogsBk})
			ecsH.SetCWLogsFactory(func(region string) ecsbackend.CWLogsBackend {
				return &cwLogsAdapter{backend: cwlogsBk, region: region}
			})
		}
	}
}
