package app

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"

	"github.com/blackbirdworks/gopherstack/internal/wiring/common"
	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
	"github.com/blackbirdworks/gopherstack/pkgs/regionpeers"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	cwbackend "github.com/blackbirdworks/gopherstack/services/cloudwatch"
	ddbbackend "github.com/blackbirdworks/gopherstack/services/dynamodb"
	ddbmodels "github.com/blackbirdworks/gopherstack/services/dynamodb/models"
	firehosebackend "github.com/blackbirdworks/gopherstack/services/firehose"
	glacierbackend "github.com/blackbirdworks/gopherstack/services/glacier"
	iotbackend "github.com/blackbirdworks/gopherstack/services/iot"
	iotanalyticsbackend "github.com/blackbirdworks/gopherstack/services/iotanalytics"
	iotdataplanebackend "github.com/blackbirdworks/gopherstack/services/iotdataplane"
	kinesisbackend "github.com/blackbirdworks/gopherstack/services/kinesis"
	kinesisanalyticsbackend "github.com/blackbirdworks/gopherstack/services/kinesisanalytics"
	kmsbackend "github.com/blackbirdworks/gopherstack/services/kms"
	lambdabackend "github.com/blackbirdworks/gopherstack/services/lambda"
	mgnbackend "github.com/blackbirdworks/gopherstack/services/mgn"
	opensearchbackend "github.com/blackbirdworks/gopherstack/services/opensearch"
	redshiftdatabackend "github.com/blackbirdworks/gopherstack/services/redshiftdata"
	s3backend "github.com/blackbirdworks/gopherstack/services/s3"
	s3controlbackend "github.com/blackbirdworks/gopherstack/services/s3control"
	sagemakerbackend "github.com/blackbirdworks/gopherstack/services/sagemaker"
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

// wireFirehoseDelivery connects the Firehose backend to S3 and Lambda so that
// buffered records are delivered to the configured S3 bucket, and optionally
// transformed by a Lambda function before delivery.
func wireFirehoseDelivery(firehoseReg, s3Reg, lambdaReg service.Registerable) {
	firehoseH, ok := firehoseReg.(*firehosebackend.Handler)
	if !ok {
		return
	}

	if s3H, s3Ok := s3Reg.(*s3backend.S3Handler); s3Ok {
		if s3Bk, bkOk := s3H.Backend.(*s3backend.InMemoryBackend); bkOk {
			if fhBk, fhOk := firehoseH.Backend.(*firehosebackend.InMemoryBackend); fhOk {
				fhBk.SetS3Backend(s3Bk)
			}
		}
	}

	if lambdaH, lambdaOk := lambdaReg.(*lambdabackend.Handler); lambdaOk {
		if lambdaBk, bkOk := lambdaH.Backend.(*lambdabackend.InMemoryBackend); bkOk {
			if fhBk, fhOk := firehoseH.Backend.(*firehosebackend.InMemoryBackend); fhOk {
				fhBk.SetLambdaBackend(lambdaBk)
			}
		}
	}
}

// wireFirehoseKinesisSource connects the Firehose backend to Kinesis so that a
// delivery stream created with KinesisStreamAsSource actually polls its source
// stream and ingests records, instead of accepting the stream and silently
// dropping ingestion forever.
func wireFirehoseKinesisSource(firehoseReg, kinesisReg service.Registerable) {
	firehoseH, ok := firehoseReg.(*firehosebackend.Handler)
	if !ok {
		return
	}

	fhBk, fhOk := firehoseH.Backend.(*firehosebackend.InMemoryBackend)
	if !fhOk {
		return
	}

	kinesisH, ok := kinesisReg.(*kinesisbackend.Handler)
	if !ok {
		return
	}

	kinesisBk, ok := kinesisH.Backend.(*kinesisbackend.InMemoryBackend)
	if !ok {
		return
	}

	fhBk.SetKinesisBackend(&kinesisStreamReaderAdapter{backend: kinesisBk})
}

// wireFirehoseRedshift connects the Firehose backend to Redshift Data so that
// a Redshift destination's COPY command, built after S3 staging, actually
// executes via the real Redshift Data API instead of logging a WARN and
// never running it.
func wireFirehoseRedshift(firehoseReg, redshiftdataReg service.Registerable) {
	firehoseH, ok := firehoseReg.(*firehosebackend.Handler)
	if !ok {
		return
	}

	fhBk, ok := firehoseH.Backend.(*firehosebackend.InMemoryBackend)
	if !ok {
		return
	}

	redshiftdataH, ok := redshiftdataReg.(*redshiftdatabackend.Handler)
	if !ok {
		return
	}

	redshiftdataBk, ok := redshiftdataH.Backend.(*redshiftdatabackend.InMemoryBackend)
	if !ok {
		return
	}

	fhBk.SetRedshiftDataBackend(&firehoseRedshiftDataExecutorAdapter{backend: redshiftdataBk})
}

// wireFirehoseOpenSearch connects Firehose to the in-process OpenSearch document store.
func wireFirehoseOpenSearch(firehoseReg, osReg service.Registerable) {
	fhH, ok := firehoseReg.(*firehosebackend.Handler)
	if !ok {
		return
	}

	fhBk, ok := fhH.Backend.(*firehosebackend.InMemoryBackend)
	if !ok {
		return
	}

	osH, ok := osReg.(*opensearchbackend.Handler)
	if !ok {
		return
	}

	fhBk.SetOpenSearchBackend(&firehoseOpenSearchAdapter{handler: osH})
}

// firehoseOpenSearchAdapter indexes Firehose documents, creating the index on first write
// as the real _bulk API does.
type firehoseOpenSearchAdapter struct {
	handler *opensearchbackend.Handler
}

func (a *firehoseOpenSearchAdapter) IndexDocument(domainName, indexName string, doc map[string]any) error {
	return a.IndexDocumentInRegion("", domainName, indexName, doc)
}

func (a *firehoseOpenSearchAdapter) IndexDocumentInRegion(
	region, domainName, indexName string, doc map[string]any,
) error {
	backend, ok := regionpeers.Backend[*opensearchbackend.InMemoryBackend](a.handler.BackendFor, region)
	if !ok {
		return errOpenSearchRegionUnavailable
	}

	_, _, _, err := backend.IndexDocument(domainName, indexName, "", doc)
	if !errors.Is(err, opensearchbackend.ErrConnectionNotFound) {
		return err
	}

	if _, cErr := backend.CreateIndex(domainName, indexName, nil, nil, nil, nil); cErr != nil {
		return cErr
	}

	_, _, _, err = backend.IndexDocument(domainName, indexName, "", doc)

	return err
}

// firehoseRedshiftDataExecutorAdapter adapts the Redshift Data backend's
// full ExecuteStatement (cluster/workgroup/secret/session-shaped) to
// firehose.RedshiftDataExecutor's narrow (sql, clusterIdentifier, database,
// dbUser) shape.
type firehoseRedshiftDataExecutorAdapter struct {
	backend *redshiftdatabackend.InMemoryBackend
}

func (a *firehoseRedshiftDataExecutorAdapter) ExecuteStatement(
	ctx context.Context, sql, clusterIdentifier, database, dbUser string,
) error {
	_, err := a.backend.ExecuteStatement(
		ctx, sql, clusterIdentifier, "", database, dbUser, "", "", false, "", nil, "",
	)

	return err
}

// wireDynamoDBS3 connects the DynamoDB backend to the S3 backend so that
// ImportTable can read source objects and ExportTableToPointInTime can write
// export data to S3.
func wireDynamoDBS3(ddbReg, s3Reg service.Registerable) {
	ddbH, ok := ddbReg.(*ddbbackend.DynamoDBHandler)
	if !ok {
		return
	}

	s3H, s3Ok := s3Reg.(*s3backend.S3Handler)
	if !s3Ok {
		return
	}

	s3Bk, bkOk := s3H.Backend.(*s3backend.InMemoryBackend)
	if !bkOk {
		return
	}

	if ddbBk, ddbBkOk := ddbH.Backend.(*ddbbackend.InMemoryDB); ddbBkOk {
		ddbBk.SetS3Backend(s3Bk)
	}
}

// wireDynamoDBKMS lets DynamoDB report INACCESSIBLE_ENCRYPTION_CREDENTIALS when a
// table's KMS key is disabled or pending deletion.
func wireDynamoDBKMS(ddbReg, kmsReg service.Registerable) {
	ddbH, ok := ddbReg.(*ddbbackend.DynamoDBHandler)
	if !ok {
		return
	}

	ddbBk, ok := ddbH.Backend.(*ddbbackend.InMemoryDB)
	if !ok {
		return
	}

	kmsH, ok := kmsReg.(*kmsbackend.Handler)
	if !ok {
		return
	}

	kmsBk, ok := kmsH.Backend.(*kmsbackend.InMemoryBackend)
	if !ok {
		return
	}

	ddbBk.SetKMSKeyStateChecker(&ddbKMSKeyStateAdapter{backend: kmsBk})
}

// ddbKMSKeyStateAdapter adapts kms.InMemoryBackend to dynamodb.KMSKeyStateChecker.
type ddbKMSKeyStateAdapter struct {
	backend *kmsbackend.InMemoryBackend
}

func (a *ddbKMSKeyStateAdapter) KMSKeyInaccessible(ctx context.Context, keyARN string) bool {
	out, err := a.backend.DescribeKey(ctx, &kmsbackend.DescribeKeyInput{KeyID: keyARN})
	if err != nil {
		return false
	}

	switch out.KeyMetadata.KeyState {
	case kmsbackend.KeyStateDisabled, kmsbackend.KeyStatePendingDeletion:
		return true
	default:
		return false
	}
}

// wireDynamoDBKinesis connects the DynamoDB backend to Kinesis so a table's
// EnableKinesisStreamingDestination destination actually receives forwarded
// mutation records instead of accepting the destination and never delivering
// anything.
func wireDynamoDBKinesis(ddbReg, kinesisReg service.Registerable) {
	ddbH, ok := ddbReg.(*ddbbackend.DynamoDBHandler)
	if !ok {
		return
	}

	ddbBk, ok := ddbH.Backend.(*ddbbackend.InMemoryDB)
	if !ok {
		return
	}

	kinesisH, ok := kinesisReg.(*kinesisbackend.Handler)
	if !ok {
		return
	}

	kinesisBk, ok := kinesisH.Backend.(*kinesisbackend.InMemoryBackend)
	if !ok {
		return
	}

	ddbBk.SetKinesisEmitter(&ddbKinesisEmitterAdapter{backend: kinesisBk})
}

// wireMGNS3 connects the MGN backend to the S3 backend so StartImport can
// read its caller-supplied S3 object and actually create SourceServers.
func wireMGNS3(mgnReg, s3Reg service.Registerable) {
	mgnH, ok := mgnReg.(*mgnbackend.Handler)
	if !ok {
		return
	}

	s3H, s3Ok := s3Reg.(*s3backend.S3Handler)
	if !s3Ok {
		return
	}

	s3Bk, bkOk := s3H.Backend.(*s3backend.InMemoryBackend)
	if !bkOk || mgnH.Backend == nil {
		return
	}

	mgnH.Backend.SetS3Backend(s3Bk)
}

// wireSageMakerS3 connects the SageMaker backend to the S3 backend so
// CreatePipeline/UpdatePipeline can fetch a PipelineDefinitionS3Location's
// object and use it as the real pipeline definition instead of failing the
// request outright.
func wireSageMakerS3(smReg, s3Reg service.Registerable) {
	smH, ok := smReg.(*sagemakerbackend.Handler)
	if !ok {
		return
	}

	s3H, s3Ok := s3Reg.(*s3backend.S3Handler)
	if !s3Ok {
		return
	}

	s3Bk, bkOk := s3H.Backend.(*s3backend.InMemoryBackend)
	if !bkOk || smH.Backend == nil {
		return
	}

	smH.Backend.SetS3Backend(s3Bk)
}

// wireGlacierS3 connects the Glacier backend to the S3 backend so a completed
// Select job writes its real OutputLocation output (job.txt/results/
// result_manifest.txt, see services/glacier/select_output.go) instead of only
// serving results via GetJobOutput.
func wireGlacierS3(glacierReg, s3Reg service.Registerable) {
	glH, ok := glacierReg.(*glacierbackend.Handler)
	if !ok {
		return
	}

	s3H, s3Ok := s3Reg.(*s3backend.S3Handler)
	if !s3Ok {
		return
	}

	s3Bk, bkOk := s3H.Backend.(*s3backend.InMemoryBackend)
	if !bkOk {
		return
	}

	glBk, glBkOk := glH.Backend.(*glacierbackend.InMemoryBackend)
	if !glBkOk {
		return
	}

	glBk.SetS3Backend(s3Bk)
}

// wireS3ControlObjectLambda connects the S3 Control backend to S3 so a
// completed PutAccessPointConfigurationForObjectLambda resolves its
// SupportingAccessPoint to the underlying bucket and configures GetObject to
// actually invoke the Lambda transform, instead of accepting the config and
// never reaching S3 (gopherstack-6o0r). s3backend.S3Handler satisfies
// s3controlbackend.ObjectLambdaConfigSink directly, so no adapter is needed.
func wireS3ControlObjectLambda(s3controlReg, s3Reg service.Registerable) {
	s3cH, ok := s3controlReg.(*s3controlbackend.Handler)
	if !ok || s3cH.Backend == nil {
		return
	}

	s3H, ok := s3Reg.(*s3backend.S3Handler)
	if !ok {
		return
	}

	s3cH.Backend.SetObjectLambdaConfigSink(s3H)
}

// iotAnalyticsThingRegistryAdapter adapts the IoT backend's DescribeThing to the
// iotanalytics.ThingRegistry interface for the "deviceRegistryEnrich" pipeline activity
// (iot:DescribeThing, per the CloudFormation docs for AWS::IoTAnalytics::Pipeline
// DeviceRegistryEnrich's RoleArn requirement).
type iotAnalyticsThingRegistryAdapter struct {
	backend *iotbackend.InMemoryBackend
}

func (a *iotAnalyticsThingRegistryAdapter) DescribeThing(thingName string) (map[string]any, error) {
	t, err := a.backend.DescribeThing(thingName)
	if err != nil {
		return nil, err
	}

	return map[string]any{
		"thingName":     t.ThingName,
		"thingId":       t.ThingID,
		"thingArn":      t.ARN,
		"thingTypeName": t.ThingTypeName,
		"attributes":    t.Attributes,
		podKeyVersion:   t.Version,
	}, nil
}

// iotAnalyticsThingShadowAdapter adapts the IoT Data Plane backend's GetThingShadow (classic
// shadow) to the iotanalytics.ThingShadowStore interface for the "deviceShadowEnrich" pipeline
// activity (iotdata:GetThingShadow).
type iotAnalyticsThingShadowAdapter struct {
	backend *iotdataplanebackend.InMemoryBackend
}

func (a *iotAnalyticsThingShadowAdapter) GetThingShadow(thingName string) (map[string]any, error) {
	doc, err := a.backend.GetThingShadow(thingName, "")
	if err != nil {
		return nil, err
	}

	var data map[string]any
	if unmarshalErr := json.Unmarshal(doc, &data, jsonx.V1()); unmarshalErr != nil {
		return nil, fmt.Errorf("iotanalytics: unmarshal thing shadow document: %w", unmarshalErr)
	}

	return data, nil
}

// wireIoTAnalyticsCrossService wires RunPipelineActivity's lambda/deviceRegistryEnrich/
// deviceShadowEnrich activities (services/iotanalytics/pipelines.go) to the real Lambda,
// IoT, and IoT Data Plane backends, following the same LambdaInvoker/adapter patterns
// wireStorageAndSecretsIntegrations already uses for SNS, Firehose, and SecretsManager.
func wireIoTAnalyticsCrossService(iotaReg, lambdaReg, iotReg, iotDPReg service.Registerable) {
	iotaH, ok := iotaReg.(*iotanalyticsbackend.Handler)
	if !ok {
		return
	}

	lambdaH, _ := lambdaReg.(*lambdabackend.Handler)
	iotH, _ := iotReg.(*iotbackend.Handler)
	iotDPH, _ := iotDPReg.(*iotdataplanebackend.Handler)

	iotaH.WireRegions(func(region string, bk *iotanalyticsbackend.InMemoryBackend) {
		if lambdaH != nil {
			lambdaBk, lbkOk := regionpeers.Backend[*lambdabackend.InMemoryBackend](lambdaH.BackendFor, region)
			if lbkOk {
				bk.SetLambdaBackend(lambdaBk)
			}
		}

		if iotH != nil {
			iotBk, ibkOk := regionpeers.Backend[*iotbackend.InMemoryBackend](iotH.BackendFor, region)
			if ibkOk {
				bk.SetThingRegistry(&iotAnalyticsThingRegistryAdapter{backend: iotBk})
			}
		}

		if iotDPH != nil {
			dpBk, dbkOk := regionpeers.Backend[*iotdataplanebackend.InMemoryBackend](iotDPH.BackendFor, region)
			if dbkOk {
				bk.SetThingShadowStore(&iotAnalyticsThingShadowAdapter{backend: dpBk})
			}
		}
	})
}

// ddbKinesisStreamRecordData mirrors the "dynamodb" node of the JSON payload
// AWS's DynamoDB Kinesis streaming destination writes per record.
type ddbKinesisStreamRecordData struct {
	Keys                        map[string]any `json:"Keys,omitempty"`
	NewImage                    map[string]any `json:"NewImage,omitempty"`
	OldImage                    map[string]any `json:"OldImage,omitempty"`
	SequenceNumber              string         `json:"SequenceNumber,omitempty"`
	StreamViewType              string         `json:"StreamViewType,omitempty"`
	ApproximateCreationDateTime int64          `json:"ApproximateCreationDateTime,omitempty"`
	SizeBytes                   int64          `json:"SizeBytes,omitempty"`
}

// ddbKinesisStreamRecord mirrors the top-level JSON payload AWS's DynamoDB
// Kinesis streaming destination writes per record.
type ddbKinesisStreamRecord struct {
	EventID      string                     `json:"eventID,omitempty"`
	EventName    string                     `json:"eventName,omitempty"`
	EventSource  string                     `json:"eventSource,omitempty"`
	RecordFormat string                     `json:"recordFormat,omitempty"`
	TableName    string                     `json:"tableName,omitempty"`
	Dynamodb     ddbKinesisStreamRecordData `json:"dynamodb"`
}

// ddbKinesisEmitterAdapter adapts the Kinesis backend to DynamoDB's
// KinesisEmitter interface so a table's EnableKinesisStreamingDestination
// destination actually receives forwarded mutation records.
// EmitDynamoDBStreamRecord must return promptly (it may be called while the
// caller holds table locks), so the PutRecord call runs in a goroutine.
type ddbKinesisEmitterAdapter struct {
	backend *kinesisbackend.InMemoryBackend
}

func (a *ddbKinesisEmitterAdapter) EmitDynamoDBStreamRecord(
	streamARN, tableName string, record ddbmodels.StreamRecord,
) {
	ctx, streamName := kinesisRefContext(context.Background(), streamARN)

	partitionKey := tableName
	if keys, err := json.Marshal(record.Keys, jsonx.V1()); err == nil {
		partitionKey = string(keys)
	}

	go func() {
		data, err := json.Marshal(ddbKinesisStreamRecord{
			EventID:      record.EventID,
			EventName:    record.EventName,
			EventSource:  "aws:dynamodb",
			RecordFormat: "application/json",
			TableName:    tableName,
			Dynamodb: ddbKinesisStreamRecordData{
				Keys:                        record.Keys,
				NewImage:                    record.NewImage,
				OldImage:                    record.OldImage,
				SequenceNumber:              record.SequenceNumber,
				StreamViewType:              record.StreamViewType,
				ApproximateCreationDateTime: record.ApproximateCreationDateTime,
				SizeBytes:                   record.SizeBytes,
			},
		}, jsonx.V1())
		if err != nil {
			return
		}

		_, _ = a.backend.PutRecord(ctx, &kinesisbackend.PutRecordInput{
			StreamName:   streamName,
			PartitionKey: partitionKey,
			Data:         data,
		})
	}()
}

// kinesisStreamReaderAdapter adapts the Kinesis backend's real
// ListShards/GetShardIterator/GetRecords (ctx+typed-struct shaped, see
// services/kinesis/records.go and shards.go) to the narrow (streamName string, limit int)
// shape shared by kinesisanalyticsbackend.KinesisStreamReader (DiscoverInputSchema sampling,
// services/kinesisanalytics/discover_schema.go) and firehose.KinesisReader
// (KinesisStreamAsSource polling, services/firehose/kinesis_source.go).
type kinesisStreamReaderAdapter struct {
	backend *kinesisbackend.InMemoryBackend
}

// kinesisTrimHorizonIteratorType is the only shard-iterator starting point both consumers of
// kinesisStreamReaderAdapter need (they just want records from the start, not a
// caller-specified position). Not kinesisbackend.iteratorTypeTrimHorizon -- that constant is
// unexported (services/kinesis/models.go:40).
const kinesisTrimHorizonIteratorType = "TRIM_HORIZON"

// kinesisRefContext resolves a stream ARN to its region-scoped context and name; a bare name stays as is.
func kinesisRefContext(ctx context.Context, ref string) (context.Context, string) {
	if common.ARNRegion(ref) == "" {
		return ctx, ref
	}

	return kinesisbackend.ContextAndNameFromStreamARN(ctx, ref)
}

func (a *kinesisStreamReaderAdapter) ListShards(streamRef string) ([]string, error) {
	ctx, streamName := kinesisRefContext(context.Background(), streamRef)

	out, err := a.backend.ListShards(ctx, &kinesisbackend.ListShardsInput{StreamName: streamName})
	if err != nil {
		return nil, err
	}

	ids := make([]string, len(out.Shards))
	for i, s := range out.Shards {
		ids[i] = s.ShardID
	}

	return ids, nil
}

func (a *kinesisStreamReaderAdapter) GetShardIterator(streamRef, shardID string) (string, error) {
	ctx, streamName := kinesisRefContext(context.Background(), streamRef)

	out, err := a.backend.GetShardIterator(ctx, &kinesisbackend.GetShardIteratorInput{
		StreamName:        streamName,
		ShardID:           shardID,
		ShardIteratorType: kinesisTrimHorizonIteratorType,
	})
	if err != nil {
		return "", err
	}

	return out.ShardIterator, nil
}

func (a *kinesisStreamReaderAdapter) GetRecords(
	shardIterator string,
	limit int,
) ([][]byte, string, error) {
	out, err := a.backend.GetRecords(context.Background(), &kinesisbackend.GetRecordsInput{
		ShardIterator: shardIterator,
		Limit:         limit,
	})
	if err != nil {
		return nil, "", err
	}

	records := make([][]byte, len(out.Records))
	for i, r := range out.Records {
		records[i] = r.Data
	}

	return records, out.NextShardIterator, nil
}

// wireKinesisAnalyticsCrossService wires DiscoverInputSchema's real sampling
// (services/kinesisanalytics/discover_schema.go) to the Kinesis and S3 backends.
// s3backend.InMemoryBackend.GetObject satisfies kinesisanalyticsbackend.S3ObjectReader
// directly (same real SDK types, no adapter -- the same no-adapter pairing as cloudwatch's
// FirehosePutter/firehose.InMemoryBackend). Kinesis needs
// kinesisStreamReaderAdapter to bridge onto KinesisStreamReader's narrow shape.
func wireKinesisAnalyticsCrossService(kaReg, kinesisReg, s3Reg service.Registerable) {
	kaH, ok := kaReg.(*kinesisanalyticsbackend.Handler)
	if !ok {
		return
	}

	kaBk, bkOk := kaH.Backend.(*kinesisanalyticsbackend.InMemoryBackend)
	if !bkOk {
		return
	}

	if kinesisH, kOk := kinesisReg.(*kinesisbackend.Handler); kOk {
		if kinesisBk, kbkOk := kinesisH.Backend.(*kinesisbackend.InMemoryBackend); kbkOk {
			kaBk.SetKinesisStreamReader(&kinesisStreamReaderAdapter{backend: kinesisBk})
		}
	}

	s3H, s3Ok := s3Reg.(*s3backend.S3Handler)
	if !s3Ok {
		return
	}

	s3Bk, s3BkOk := s3H.Backend.(*s3backend.InMemoryBackend)
	if !s3BkOk {
		return
	}

	kaBk.SetS3ObjectReader(s3Bk)
}
