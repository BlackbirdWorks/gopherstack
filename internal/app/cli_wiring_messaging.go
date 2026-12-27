package app

import (
	"context"

	"github.com/blackbirdworks/gopherstack/internal/wiring/messaging"
	"github.com/blackbirdworks/gopherstack/pkgs/config"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	awsconfigbackend "github.com/blackbirdworks/gopherstack/services/awsconfig"
	cwbackend "github.com/blackbirdworks/gopherstack/services/cloudwatch"
	ebbackend "github.com/blackbirdworks/gopherstack/services/eventbridge"
	kinesisbackend "github.com/blackbirdworks/gopherstack/services/kinesis"
	lambdabackend "github.com/blackbirdworks/gopherstack/services/lambda"
	s3backend "github.com/blackbirdworks/gopherstack/services/s3"
	sesbackend "github.com/blackbirdworks/gopherstack/services/ses"
	sesv2backend "github.com/blackbirdworks/gopherstack/services/sesv2"
	snsbackend "github.com/blackbirdworks/gopherstack/services/sns"
	sqsbackend "github.com/blackbirdworks/gopherstack/services/sqs"
)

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
			targets.SQSSender = messaging.NewSQSSender(sqsBk)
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
