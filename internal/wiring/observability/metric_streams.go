package observability

import (
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	cwbackend "github.com/blackbirdworks/gopherstack/services/cloudwatch"
	firehosebackend "github.com/blackbirdworks/gopherstack/services/firehose"
)

// wireCloudWatchFirehose connects the CloudWatch backend to Firehose so that a
// metric stream's matched data is actually delivered to its configured
// delivery stream. firehose.InMemoryBackend satisfies cloudwatch.FirehosePutter
// directly, so no adapter is needed.
func wireCloudWatchFirehose(cwReg, firehoseReg service.Registerable) {
	cwH, ok := cwReg.(*cwbackend.Handler)
	if !ok {
		return
	}

	cwBk, ok := cwH.Backend.(*cwbackend.InMemoryBackend)
	if !ok {
		return
	}

	firehoseH, ok := firehoseReg.(*firehosebackend.Handler)
	if !ok {
		return
	}

	fhBk, ok := firehoseH.Backend.(*firehosebackend.InMemoryBackend)
	if !ok {
		return
	}

	cwBk.SetFirehosePutter(fhBk)
}
