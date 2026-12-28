package app

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/internal/wiring/messaging"
	"github.com/blackbirdworks/gopherstack/internal/wiring/wiringtest"
	"github.com/blackbirdworks/gopherstack/pkgs/arn"
	"github.com/blackbirdworks/gopherstack/pkgs/config"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	cwlogsbackend "github.com/blackbirdworks/gopherstack/services/cloudwatchlogs"
	ecsbackend "github.com/blackbirdworks/gopherstack/services/ecs"
	ebbackend "github.com/blackbirdworks/gopherstack/services/eventbridge"
	firehosebackend "github.com/blackbirdworks/gopherstack/services/firehose"
	kinesisbackend "github.com/blackbirdworks/gopherstack/services/kinesis"
	sfnbackend "github.com/blackbirdworks/gopherstack/services/stepfunctions"
)

// TestWireEventBridgeDelivery_KinesisFirehoseECSStepFunctionsCloudWatchLogs exercises the
// exact composition-root wiring cli.go's initializeServices performs (messaging.WireEventBridgeTargets)
// against REAL Kinesis, Firehose, ECS, Step Functions, and CloudWatch Logs backends, proving
// that EventBridge rule targets of these types are actually delivered to, instead of silently
// no-opping (dt.KinesisStream/dt.KinesisFirehose/dt.ECS/dt.StepFunctions/dt.CloudWatchLogs were
// never populated before this wiring existed).
func TestWireEventBridgeDelivery_KinesisFirehoseECSStepFunctionsCloudWatchLogs(t *testing.T) {
	t.Parallel()

	ebBk := ebbackend.NewInMemoryBackendWithConfig(config.DefaultAccountID, config.DefaultRegion)
	ebH := ebbackend.NewHandler(ebBk)

	kinesisClock := wiringtest.NewFakeClock(time.Now())
	kinesisBk := kinesisbackend.NewInMemoryBackendWithConfig(config.DefaultAccountID, config.DefaultRegion).
		WithClock(kinesisClock.Now)
	kinesisH := kinesisbackend.NewHandler(kinesisBk)

	firehoseBk := firehosebackend.NewInMemoryBackend(config.DefaultAccountID, config.DefaultRegion)
	firehoseH := firehosebackend.NewHandler(firehoseBk)

	ecsBk := ecsbackend.NewInMemoryBackend(config.DefaultAccountID, config.DefaultRegion, nil)
	ecsH := ecsbackend.NewHandler(ecsBk)

	sfnBk := sfnbackend.NewInMemoryBackendWithConfig(config.DefaultAccountID, config.DefaultRegion)
	sfnH := sfnbackend.NewHandler(sfnBk)

	cwlogsBk := cwlogsbackend.NewInMemoryBackendWithConfig(config.DefaultAccountID, config.DefaultRegion)
	cwlogsH := cwlogsbackend.NewHandler(cwlogsBk)

	// This is the exact call cli.go's initializeServices makes (lambda/sqs/sns omitted: not
	// under test here — covered by TestWireSNSToLambdaFirehose_EndToEndDelivery-style tests).
	messaging.WireEventBridgeTargets(map[string]service.Registerable{
		"EventBridge": ebH, "Kinesis": kinesisH, "Firehose": firehoseH, "ECS": ecsH,
		"StepFunctions": sfnH, "CloudWatchLogs": cwlogsH,
	})

	ctx := context.Background()
	region := config.DefaultRegion
	accountID := config.DefaultAccountID

	// --- Fixtures for each target type. ---

	require.NoError(t, kinesisBk.CreateStream(ctx, &kinesisbackend.CreateStreamInput{StreamName: "wiring-stream"}))
	kinesisClock.Advance(wiringtest.StreamSettleWait)
	streamDesc, err := kinesisBk.DescribeStream(ctx, &kinesisbackend.DescribeStreamInput{StreamName: "wiring-stream"})
	require.NoError(t, err)
	require.NotEmpty(t, streamDesc.Shards)

	fhStream, err := firehoseBk.CreateDeliveryStream(ctx, firehosebackend.CreateDeliveryStreamInput{
		Name: "wiring-fh",
		S3Destination: &firehosebackend.S3DestinationDescription{
			BucketARN: "arn:aws:s3:::wiring-bucket",
			BufferingHints: &firehosebackend.BufferingHints{
				SizeInMBs:         128,
				IntervalInSeconds: 900,
			},
		},
	})
	require.NoError(t, err)
	s3mock := &wiringtest.S3Storer{}
	firehoseBk.SetS3Backend(s3mock)

	_, err = ecsBk.RegisterTaskDefinition(ecsbackend.RegisterTaskDefinitionInput{
		Family:               "wiring-eb-td",
		ContainerDefinitions: []ecsbackend.ContainerDefinition{{Name: "c", Image: "busybox"}},
	})
	require.NoError(t, err)
	ecsClusterARN := arn.Build("ecs", region, accountID, "cluster/default")

	smDef := `{"StartAt":"P","States":{"P":{"Type":"Pass","End":true}}}`
	sm, err := sfnBk.CreateStateMachine(ctx, "wiring-eb-sm", smDef, "arn:role", "STANDARD")
	require.NoError(t, err)

	_, err = cwlogsBk.CreateLogGroup(ctx, "wiring-lg", "", "")
	require.NoError(t, err)
	_, err = cwlogsBk.CreateLogStream(ctx, "wiring-lg", "EventBridge")
	require.NoError(t, err)
	logGroupARN := arn.Build("logs", region, accountID, "log-group:wiring-lg")

	// --- Rule matching a single source, with one target per service under test. ---

	_, err = ebBk.PutRule(ctx, ebbackend.PutRuleInput{
		Name:         "wiring-rule",
		EventPattern: `{"source":["wiring.delivery"]}`,
		State:        "ENABLED",
	})
	require.NoError(t, err)

	kinesisARN := arn.Build("kinesis", region, accountID, "stream/wiring-stream")

	_, err = ebBk.PutTargets(ctx, "wiring-rule", "", []ebbackend.Target{
		{ID: "kinesis", Arn: kinesisARN, Input: `{"k":"v"}`},
		{ID: "firehose", Arn: fhStream.ARN, Input: `{"f":"v"}`},
		{ID: "ecs", Arn: ecsClusterARN, Input: `{"TaskDefinition":"wiring-eb-td","Cluster":"default"}`},
		{ID: "sfn", Arn: sm.StateMachineArn, Input: `{"s":"v"}`},
		{ID: "cwlogs", Arn: logGroupARN, Input: `{"l":"v"}`},
	})
	require.NoError(t, err)

	_, err = ebBk.PutEvents(ctx, []ebbackend.EventEntry{
		{Source: "wiring.delivery", DetailType: "Wiring", Detail: "{}"},
	})
	require.NoError(t, err)

	// --- Assert each target actually received the delivery. ---

	t.Run("Kinesis", func(t *testing.T) {
		t.Parallel()

		it, itErr := kinesisBk.GetShardIterator(ctx, &kinesisbackend.GetShardIteratorInput{
			StreamName:        "wiring-stream",
			ShardID:           streamDesc.Shards[0].ShardID,
			ShardIteratorType: "TRIM_HORIZON",
		})
		require.NoError(t, itErr)

		var recs *kinesisbackend.GetRecordsOutput
		require.Eventually(t, func() bool {
			var getErr error
			recs, getErr = kinesisBk.GetRecords(ctx, &kinesisbackend.GetRecordsInput{ShardIterator: it.ShardIterator})

			return getErr == nil && len(recs.Records) > 0
		}, 5*time.Second, 50*time.Millisecond, "EventBridge must have delivered to the real Kinesis backend")
		assert.Contains(t, string(recs.Records[0].Data), `"k":"v"`)
	})

	t.Run("Firehose", func(t *testing.T) {
		t.Parallel()

		require.Eventually(t, func() bool {
			firehoseBk.FlushAll(ctx)

			return len(s3mock.Calls) > 0
		}, 5*time.Second, 50*time.Millisecond, "EventBridge must have delivered to the real Firehose backend")
		assert.Contains(t, string(s3mock.Calls[len(s3mock.Calls)-1].Body), `"f":"v"`)
	})

	t.Run("ECS", func(t *testing.T) {
		t.Parallel()

		require.Eventually(t, func() bool {
			tasks, listErr := ecsBk.ListTasks("default")

			return listErr == nil && len(tasks) > 0
		}, 5*time.Second, 50*time.Millisecond, "EventBridge must have delivered to the real ECS backend")
	})

	t.Run("StepFunctions", func(t *testing.T) {
		t.Parallel()

		require.Eventually(t, func() bool {
			execs, _, listErr := sfnBk.ListExecutions(sm.StateMachineArn, "", "", 10)

			return listErr == nil && len(execs) > 0
		}, 5*time.Second, 50*time.Millisecond, "EventBridge must have delivered to the real Step Functions backend")
	})

	t.Run("CloudWatchLogs", func(t *testing.T) {
		t.Parallel()

		require.Eventually(t, func() bool {
			events, _, _, getErr := cwlogsBk.GetLogEvents(ctx, "wiring-lg", "EventBridge", nil, nil, 10, "", true)

			return getErr == nil && len(events) > 0
		}, 5*time.Second, 50*time.Millisecond, "EventBridge must have delivered to the real CloudWatch Logs backend")
	})

	t.Run("APIDestinationsSelfWired", func(t *testing.T) {
		t.Parallel()

		// EventBridge resolves its own API destinations; assert the backend satisfies the
		// resolver interface used by dt.APIDestinations (no separate adapter needed).
		_, ok := ebBk.ResolveAPIDestination("arn:aws:events:" + region + ":" + accountID + ":api-destination/none/1")
		assert.False(t, ok, "unknown API destination should resolve to false, not panic")
	})
}
