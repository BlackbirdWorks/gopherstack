package app

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbsdktypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/gopherstack/internal/wiring/common"
	"github.com/blackbirdworks/gopherstack/internal/wiring/messaging"
	"github.com/blackbirdworks/gopherstack/pkgs/logger"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	appsyncbackend "github.com/blackbirdworks/gopherstack/services/appsync"
	cwbackend "github.com/blackbirdworks/gopherstack/services/cloudwatch"
	cwlogsbackend "github.com/blackbirdworks/gopherstack/services/cloudwatchlogs"
	cognitoidpbackend "github.com/blackbirdworks/gopherstack/services/cognitoidp"
	ddbbackend "github.com/blackbirdworks/gopherstack/services/dynamodb"
	ddbmodels "github.com/blackbirdworks/gopherstack/services/dynamodb/models"
	firehosebackend "github.com/blackbirdworks/gopherstack/services/firehose"
	iambackend "github.com/blackbirdworks/gopherstack/services/iam"
	iotbackend "github.com/blackbirdworks/gopherstack/services/iot"
	iotdataplanebackend "github.com/blackbirdworks/gopherstack/services/iotdataplane"
	kinesisbackend "github.com/blackbirdworks/gopherstack/services/kinesis"
	lambdabackend "github.com/blackbirdworks/gopherstack/services/lambda"
	secretsmanagerbackend "github.com/blackbirdworks/gopherstack/services/secretsmanager"
	sqsbackend "github.com/blackbirdworks/gopherstack/services/sqs"
	stsbackend "github.com/blackbirdworks/gopherstack/services/sts"
)

// cwLogsAdapter adapts the CloudWatch Logs InMemoryBackend to the lambda.CWLogsBackend interface.
type cwLogsAdapter struct {
	backend *cwlogsbackend.InMemoryBackend
	region  string
}

// ForRegion binds the adapter to region so a sibling Lambda backend logs into its own region.
func (a *cwLogsAdapter) ForRegion(region string) lambdabackend.CWLogsBackend {
	return &cwLogsAdapter{backend: a.backend, region: region}
}

func (a *cwLogsAdapter) ctx() context.Context {
	if a.region == "" {
		return context.Background()
	}

	return cwlogsbackend.WithRegion(context.Background(), a.region)
}

func (a *cwLogsAdapter) EnsureLogGroupAndStream(groupName, streamName string) error {
	if _, err := a.backend.CreateLogGroup(a.ctx(), groupName, "", ""); err != nil &&
		!errors.Is(err, cwlogsbackend.ErrLogGroupAlreadyExists) {
		return err
	}

	if _, err := a.backend.CreateLogStream(a.ctx(), groupName, streamName); err != nil &&
		!errors.Is(err, cwlogsbackend.ErrLogStreamAlreadyExist) {
		return err
	}

	return nil
}

func (a *cwLogsAdapter) LogGroupExists(groupName string) bool {
	groups, _, err := a.backend.DescribeLogGroupsFiltered(a.ctx(), groupName, "", "", 1,
		func(g cwlogsbackend.LogGroup) bool { return g.LogGroupName == groupName })

	return err == nil && len(groups) > 0
}

func (a *cwLogsAdapter) PutLogLines(groupName, streamName string, messages []string) error {
	events := make([]cwlogsbackend.InputLogEvent, len(messages))
	now := time.Now().UnixMilli()

	for i, msg := range messages {
		events[i] = cwlogsbackend.InputLogEvent{Message: msg, Timestamp: now}
	}

	_, err := a.backend.PutLogEvents(a.ctx(), groupName, streamName, "", events)

	return err
}

// wireCWLogsSubscriptionFilters wires the CloudWatch Logs subscription filter delivery
// to Lambda, Kinesis, and Firehose backends.
func wireCWLogsSubscriptionFilters(
	ctx context.Context,
	cwlogsReg, lambdaReg, kinesisReg, firehoseReg service.Registerable,
) {
	cwlogsH, ok := cwlogsReg.(*cwlogsbackend.Handler)
	if !ok {
		return
	}

	cwlogsBk, bkOk := cwlogsH.Backend.(*cwlogsbackend.InMemoryBackend)
	if !bkOk {
		return
	}

	d := &cwlogsSubscriptionDeliverer{}

	if lambdaH, lambdaOk := lambdaReg.(*lambdabackend.Handler); lambdaOk {
		if lambdaBk, bk2Ok := lambdaH.Backend.(*lambdabackend.InMemoryBackend); bk2Ok {
			d.lambda = lambdaBk
		}
	}

	if kinesisH, kinesisOk := kinesisReg.(*kinesisbackend.Handler); kinesisOk {
		if kinesisBk, bk2Ok := kinesisH.Backend.(*kinesisbackend.InMemoryBackend); bk2Ok {
			d.kinesis = kinesisBk
		}
	}

	if firehoseH, firehoseOk := firehoseReg.(*firehosebackend.Handler); firehoseOk {
		if fhBk, fhBkOk := firehoseH.Backend.(*firehosebackend.InMemoryBackend); fhBkOk {
			d.firehose = fhBk
		} else {
			logger.Load(ctx).
				WarnContext(ctx, "cwlogs: firehose backend is not *InMemoryBackend; subscription delivery to firehose disabled")
		}
	}

	cwlogsBk.SetSubscriptionDeliverer(d)
}

// cwlogsSubscriptionDeliverer delivers CloudWatch Logs subscription filter payloads to
// Lambda, Kinesis, and Firehose destinations by parsing the destination ARN.
type cwlogsSubscriptionDeliverer struct {
	lambda   *lambdabackend.InMemoryBackend
	kinesis  *kinesisbackend.InMemoryBackend
	firehose *firehosebackend.InMemoryBackend
}

func (d *cwlogsSubscriptionDeliverer) DeliverLogEvents(
	ctx context.Context, destinationArn string, payload []byte,
) error {
	// ARN format: arn:aws:<service>:<region>:<account>:<resource>
	const arnParts = 6
	parts := strings.SplitN(destinationArn, ":", arnParts)
	const arnServiceIdx = 2
	const arnResourceIdx = 5

	if len(parts) < arnParts {
		return nil
	}

	service := parts[arnServiceIdx]
	resource := parts[arnResourceIdx]

	switch service {
	case "lambda":
		if d.lambda == nil {
			return nil
		}
		// resource is "function:<name>" or just "<name>"
		_, _, err := d.lambda.InvokeFunction(
			ctx,
			destinationArn,
			lambdabackend.InvocationTypeEvent,
			payload,
		)

		return err
	case kinesisServiceName:
		if d.kinesis == nil {
			return nil
		}
		kctx, streamName := messaging.KinesisRefContext(ctx, destinationArn)
		_, err := d.kinesis.PutRecord(kctx, &kinesisbackend.PutRecordInput{
			StreamName:   streamName,
			PartitionKey: "cwlogs",
			Data:         payload,
		})

		return err
	case "firehose":
		if d.firehose == nil {
			return nil
		}
		// resource is "deliverystream/<name>"
		streamName := strings.TrimPrefix(resource, "deliverystream/")

		return d.firehose.PutRecord(inRegion(ctx, common.ARNRegion(destinationArn)), streamName, payload)
	}

	return nil
}

// wireCWLogsMetricEmitter connects the CloudWatch Logs backend to the CloudWatch Metrics backend
// so that metric filter matches on PutLogEvents are forwarded as CloudWatch metric data points.
func wireCWLogsMetricEmitter(cwlogsReg, cwReg service.Registerable) {
	cwlogsH, ok := cwlogsReg.(*cwlogsbackend.Handler)
	if !ok {
		return
	}

	cwlogsBk, bkOk := cwlogsH.Backend.(*cwlogsbackend.InMemoryBackend)
	if !bkOk {
		return
	}

	cwH, cwOk := cwReg.(*cwbackend.Handler)
	if !cwOk {
		return
	}

	cwlogsBk.SetMetricEmitter(regionalMetricEmitter(cwH))
}

// wireIAMToSTS connects the IAM backend to STS so that AssumeRole can validate
// ExternalId conditions and enforce per-role MaxSessionDuration limits.
func wireIAMToSTS(iamReg, stsReg service.Registerable) {
	iamH, iamOk := iamReg.(*iambackend.Handler)
	stsH, stsOk := stsReg.(*stsbackend.Handler)

	if !iamOk || !stsOk {
		return
	}

	iamBk, iamBkOk := iamH.Backend.(*iambackend.InMemoryBackend)
	stsBk, stsBkOk := stsH.Backend.(*stsbackend.InMemoryBackend)

	if !iamBkOk || !stsBkOk {
		return
	}

	stsBk.SetRoleLookup(&iamRoleLookupAdapter{backend: iamBk})
	stsBk.SetOIDCLookup(iamBk)
}

// iamRoleLookupAdapter adapts the IAM backend to the STS RoleLookup interface.
type iamRoleLookupAdapter struct {
	backend *iambackend.InMemoryBackend
}

// GetRoleByArn looks up the IAM role by ARN and returns STS-relevant metadata.
func (a *iamRoleLookupAdapter) GetRoleByArn(roleArn string) (*stsbackend.RoleMeta, error) {
	role, err := a.backend.GetRoleByArn(roleArn)
	if err != nil {
		return nil, err
	}

	return &stsbackend.RoleMeta{
		TrustPolicy:        role.AssumeRolePolicyDocument,
		MaxSessionDuration: role.MaxSessionDuration,
	}, nil
}

// GetUserArnByAccessKeyID looks up the IAM user ARN by access key ID.
func (a *iamRoleLookupAdapter) GetUserArnByAccessKeyID(accessKeyID string) (string, error) {
	return a.backend.GetUserArnByAccessKeyID(accessKeyID)
}

// GetUserIDByAccessKeyID looks up the IAM user's unique ID (AIDA...) by access key ID.
func (a *iamRoleLookupAdapter) GetUserIDByAccessKeyID(accessKeyID string) (string, error) {
	return a.backend.GetUserIDByAccessKeyID(accessKeyID)
}

// wireSecretsManagerLambda wires the Lambda invoker into the SecretsManager handler
// so that RotateSecret with a RotationLambdaARN invokes the Lambda function.
func wireSecretsManagerLambda(smReg, lambdaReg service.Registerable) {
	smH, ok := smReg.(*secretsmanagerbackend.Handler)
	if !ok {
		return
	}

	if lambdaH, lambdaOk := lambdaReg.(*lambdabackend.Handler); lambdaOk {
		if lambdaBk, bkOk := lambdaH.Backend.(*lambdabackend.InMemoryBackend); bkOk {
			smH.SetLambdaInvoker(lambdaBk)
		}
	}
}

// wireIoTRules connects the IoT rule dispatcher to SQS and Lambda backends, and
// wires the IoT MQTT broker into the IoT Data Plane backend.
func wireIoTRules(iotReg, iotDPReg, sqsReg, lambdaReg service.Registerable) {
	iotH, ok := iotReg.(*iotbackend.Handler)
	if !ok {
		return
	}

	iotBk, bkOk := iotH.Backend.(*iotbackend.InMemoryBackend)
	if !bkOk {
		return
	}

	var sqsBk *sqsbackend.InMemoryBackend
	var lambdaBk *lambdabackend.InMemoryBackend

	if sqsH, sqsOk := sqsReg.(*sqsbackend.Handler); sqsOk {
		sqsBk, _ = sqsH.Backend.(*sqsbackend.InMemoryBackend)
	}

	if lambdaH, lamOk := lambdaReg.(*lambdabackend.Handler); lamOk {
		lambdaBk, _ = lambdaH.Backend.(*lambdabackend.InMemoryBackend)
	}

	iotBk.SetRuleDispatcher(&iotRuleDispatcher{sqs: sqsBk, lambda: lambdaBk})

	// Wire the MQTT broker into the IoT Data Plane backend.
	if iotDPReg != nil {
		if dpH, dpOk := iotDPReg.(*iotdataplanebackend.Handler); dpOk {
			if dpBk, dpBkOk := dpH.Backend.(*iotdataplanebackend.InMemoryBackend); dpBkOk {
				dpBk.SetBroker(iotH.Broker())
			}
		}
	}
}

// wireAppSyncLambda connects the AppSync backend to the Lambda backend so that
// LAMBDA data source resolvers can invoke Lambda functions.
func wireAppSyncLambda(appSyncReg, lambdaReg service.Registerable) {
	appSyncH, ok := appSyncReg.(*appsyncbackend.Handler)
	if !ok {
		return
	}

	appSyncBk, bkOk := appSyncH.Backend.(*appsyncbackend.InMemoryBackend)
	if !bkOk {
		return
	}

	if lambdaH, lambdaOk := lambdaReg.(*lambdabackend.Handler); lambdaOk {
		if lambdaBk, bk2Ok := lambdaH.Backend.(*lambdabackend.InMemoryBackend); bk2Ok {
			appSyncBk.SetLambdaInvoker(lambdaBk)
		}
	}
}

// wireAppSyncCognito connects the AppSync backend to Cognito's JWKS provider
// so AMAZON_COGNITO_USER_POOLS and OPENID_CONNECT GraphQL auth verify JWT
// signatures instead of only checking their config exists.
func wireAppSyncCognito(appSyncReg, cognitoReg service.Registerable) {
	appSyncH, ok := appSyncReg.(*appsyncbackend.Handler)
	if !ok {
		return
	}

	appSyncBk, bkOk := appSyncH.Backend.(*appsyncbackend.InMemoryBackend)
	if !bkOk {
		return
	}

	if cognitoH, cogOk := cognitoReg.(*cognitoidpbackend.Handler); cogOk {
		appSyncBk.SetJWKSProvider(cognitoH)
	}
}

// sigV4SecretOf returns the configured --sigv4-secret, or empty when appCtx carries no CLI.
func sigV4SecretOf(appCtx *service.AppContext) string {
	if cli, ok := appCtx.Config.(*CLI); ok {
		return cli.SigV4Secret
	}

	return ""
}

// wireAppSyncSigV4 passes --sigv4-secret to AppSync so AWS_IAM GraphQL auth verifies against it.
func wireAppSyncSigV4(appSyncReg service.Registerable, secret string) {
	appSyncH, ok := appSyncReg.(*appsyncbackend.Handler)
	if !ok {
		return
	}

	if appSyncBk, bkOk := appSyncH.Backend.(*appsyncbackend.InMemoryBackend); bkOk {
		appSyncBk.SetSigV4Secret(secret)
	}
}

// iotRuleDispatcher adapts the SQS and Lambda backends to the IoT RuleDispatcher interface.
type iotRuleDispatcher struct {
	sqs    *sqsbackend.InMemoryBackend
	lambda *lambdabackend.InMemoryBackend
}

func (d *iotRuleDispatcher) SendToSQS(region, queueURL, body string) error {
	if d.sqs == nil {
		return nil
	}

	_, err := d.sqs.SendMessage(&sqsbackend.SendMessageInput{
		QueueURL:    queueURL,
		Region:      region,
		MessageBody: body,
	})

	return err
}

// wireAppSyncDynamoDB connects the AppSync backend to the DynamoDB backend so that
// AMAZON_DYNAMODB data source resolvers can perform GetItem/PutItem operations.
func wireAppSyncDynamoDB(appSyncReg, ddbReg service.Registerable) {
	appSyncH, ok := appSyncReg.(*appsyncbackend.Handler)
	if !ok {
		return
	}

	appSyncBk, bkOk := appSyncH.Backend.(*appsyncbackend.InMemoryBackend)
	if !bkOk {
		return
	}

	if ddbH, ddbOk := ddbReg.(*ddbbackend.DynamoDBHandler); ddbOk {
		if ddbBk, bk3Ok := ddbH.Backend.(*ddbbackend.InMemoryDB); bk3Ok {
			appSyncBk.SetDynamoDBBackend(&dynamoDBAdapter{db: ddbBk})
		}
	}
}

// dynamoDBAdapter adapts ddbbackend.InMemoryDB to the appsync.DynamoDBBackend interface
// by converting between the wire (map[string]any) format and the SDK AttributeValue format.
type dynamoDBAdapter struct {
	db *ddbbackend.InMemoryDB
}

func (a *dynamoDBAdapter) GetItemRaw(
	ctx context.Context,
	tableName string,
	key map[string]any,
) (map[string]any, error) {
	sdkKey, err := ddbmodels.ToSDKItem(key)
	if err != nil {
		return nil, fmt.Errorf("appsync ddb adapter: marshal key: %w", err)
	}

	out, err := a.db.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: &tableName,
		Key:       sdkKey,
	})
	if err != nil {
		return nil, appsyncDDBError(err)
	}

	return ddbmodels.FromSDKItem(out.Item), nil
}

func (a *dynamoDBAdapter) PutItemRaw(
	ctx context.Context,
	tableName string,
	item map[string]any,
	cond *appsyncbackend.DDBExpression,
) error {
	sdkItem, err := ddbmodels.ToSDKItem(item)
	if err != nil {
		return fmt.Errorf("appsync ddb adapter: marshal item: %w", err)
	}

	in := &dynamodb.PutItemInput{TableName: &tableName, Item: sdkItem}
	if cond != nil {
		if in.ConditionExpression, in.ExpressionAttributeNames, in.ExpressionAttributeValues, err =
			appsyncExpr(cond); err != nil {
			return err
		}
	}

	_, err = a.db.PutItem(ctx, in)

	return appsyncDDBError(err)
}

func (a *dynamoDBAdapter) UpdateItemRaw(
	ctx context.Context,
	tableName string,
	key map[string]any,
	update appsyncbackend.DDBExpression,
	cond *appsyncbackend.DDBExpression,
) (map[string]any, error) {
	sdkKey, err := ddbmodels.ToSDKItem(key)
	if err != nil {
		return nil, fmt.Errorf("appsync ddb adapter: marshal key: %w", err)
	}

	in := &dynamodb.UpdateItemInput{
		TableName: &tableName, Key: sdkKey, ReturnValues: ddbsdktypes.ReturnValueAllNew,
	}

	names, values := maps.Clone(update.Names), maps.Clone(update.Values)
	if names == nil {
		names = map[string]string{}
	}

	if values == nil {
		values = map[string]any{}
	}

	in.UpdateExpression = &update.Expression

	if cond != nil {
		in.ConditionExpression = &cond.Expression

		maps.Copy(names, cond.Names)
		maps.Copy(values, cond.Values)
	}

	if len(names) > 0 {
		in.ExpressionAttributeNames = names
	}

	if len(values) > 0 {
		if in.ExpressionAttributeValues, err = ddbmodels.ToSDKItem(values); err != nil {
			return nil, fmt.Errorf("appsync ddb adapter: marshal values: %w", err)
		}
	}

	out, err := a.db.UpdateItem(ctx, in)
	if err != nil {
		return nil, appsyncDDBError(err)
	}

	return ddbmodels.FromSDKItem(out.Attributes), nil
}

func (a *dynamoDBAdapter) DeleteItemRaw(
	ctx context.Context,
	tableName string,
	key map[string]any,
	cond *appsyncbackend.DDBExpression,
) (map[string]any, error) {
	sdkKey, err := ddbmodels.ToSDKItem(key)
	if err != nil {
		return nil, fmt.Errorf("appsync ddb adapter: marshal key: %w", err)
	}

	in := &dynamodb.DeleteItemInput{TableName: &tableName, Key: sdkKey, ReturnValues: ddbsdktypes.ReturnValueAllOld}
	if cond != nil {
		if in.ConditionExpression, in.ExpressionAttributeNames, in.ExpressionAttributeValues, err =
			appsyncExpr(cond); err != nil {
			return nil, err
		}
	}

	out, err := a.db.DeleteItem(ctx, in)
	if err != nil {
		return nil, appsyncDDBError(err)
	}

	return ddbmodels.FromSDKItem(out.Attributes), nil
}

func (a *dynamoDBAdapter) QueryRaw(ctx context.Context, q *appsyncbackend.DDBQuery) (*appsyncbackend.DDBPage, error) {
	in := &dynamodb.QueryInput{
		TableName:        &q.Table,
		Limit:            &q.Limit,
		ConsistentRead:   &q.Consistent,
		ScanIndexForward: aws.Bool(!q.Descending),
	}

	if q.Index != "" {
		in.IndexName = &q.Index
	}

	in.KeyConditionExpression = &q.KeyCondition

	if q.Filter != "" {
		in.FilterExpression = &q.Filter
	}

	var err error

	in.ExpressionAttributeNames, in.ExpressionAttributeValues, in.ExclusiveStartKey, err = appsyncQueryArgs(q)
	if err != nil {
		return nil, err
	}

	out, err := a.db.Query(ctx, in)
	if err != nil {
		return nil, appsyncDDBError(err)
	}

	return appsyncPage(out.Items, out.LastEvaluatedKey, out.ScannedCount), nil
}

func (a *dynamoDBAdapter) ScanRaw(ctx context.Context, q *appsyncbackend.DDBQuery) (*appsyncbackend.DDBPage, error) {
	in := &dynamodb.ScanInput{TableName: &q.Table, Limit: &q.Limit, ConsistentRead: &q.Consistent}
	if q.Index != "" {
		in.IndexName = &q.Index
	}

	if q.Filter != "" {
		in.FilterExpression = &q.Filter
	}

	var err error

	in.ExpressionAttributeNames, in.ExpressionAttributeValues, in.ExclusiveStartKey, err = appsyncQueryArgs(q)
	if err != nil {
		return nil, err
	}

	out, err := a.db.Scan(ctx, in)
	if err != nil {
		return nil, appsyncDDBError(err)
	}

	return appsyncPage(out.Items, out.LastEvaluatedKey, out.ScannedCount), nil
}

func (a *dynamoDBAdapter) BatchGetItemRaw(
	ctx context.Context,
	keys map[string][]map[string]any,
) (map[string][]map[string]any, error) {
	req := make(map[string]ddbsdktypes.KeysAndAttributes, len(keys))

	for table, list := range keys {
		sdkKeys := make([]map[string]ddbsdktypes.AttributeValue, len(list))

		for i, k := range list {
			sk, err := ddbmodels.ToSDKItem(k)
			if err != nil {
				return nil, fmt.Errorf("appsync ddb adapter: marshal key: %w", err)
			}

			sdkKeys[i] = sk
		}

		req[table] = ddbsdktypes.KeysAndAttributes{Keys: sdkKeys}
	}

	out, err := a.db.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: req})
	if err != nil {
		return nil, appsyncDDBError(err)
	}

	res := make(map[string][]map[string]any, len(out.Responses))
	for table, items := range out.Responses {
		for _, it := range items {
			res[table] = append(res[table], ddbmodels.FromSDKItem(it))
		}
	}

	return res, nil
}

func (a *dynamoDBAdapter) BatchWriteItemRaw(
	ctx context.Context,
	writes map[string][]appsyncbackend.DDBWrite,
) error {
	req := make(map[string][]ddbsdktypes.WriteRequest, len(writes))

	for table, list := range writes {
		for _, w := range list {
			if w.Item != nil {
				item, err := ddbmodels.ToSDKItem(w.Item)
				if err != nil {
					return fmt.Errorf("appsync ddb adapter: marshal item: %w", err)
				}

				req[table] = append(
					req[table],
					ddbsdktypes.WriteRequest{PutRequest: &ddbsdktypes.PutRequest{Item: item}},
				)

				continue
			}

			key, err := ddbmodels.ToSDKItem(w.Key)
			if err != nil {
				return fmt.Errorf("appsync ddb adapter: marshal key: %w", err)
			}

			req[table] = append(
				req[table],
				ddbsdktypes.WriteRequest{DeleteRequest: &ddbsdktypes.DeleteRequest{Key: key}},
			)
		}
	}

	out, err := a.db.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: req})
	if err != nil {
		return appsyncDDBError(err)
	}

	if len(out.UnprocessedItems) > 0 {
		return &appsyncbackend.DynamoDBError{
			Code: "ProvisionedThroughputExceededException", Message: "batch write left unprocessed items",
		}
	}

	return nil
}

func (a *dynamoDBAdapter) TransactGetItemsRaw(
	ctx context.Context,
	gets []appsyncbackend.DDBTransactGet,
) ([]map[string]any, error) {
	items := make([]ddbsdktypes.TransactGetItem, len(gets))

	for i, g := range gets {
		key, err := ddbmodels.ToSDKItem(g.Key)
		if err != nil {
			return nil, fmt.Errorf("appsync ddb adapter: marshal key: %w", err)
		}

		items[i] = ddbsdktypes.TransactGetItem{Get: &ddbsdktypes.Get{TableName: aws.String(g.Table), Key: key}}
	}

	out, err := a.db.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: items})
	if err != nil {
		return nil, appsyncTransactError(err)
	}

	res := make([]map[string]any, len(out.Responses))
	for i, r := range out.Responses {
		res[i] = ddbmodels.FromSDKItem(r.Item)
	}

	return res, nil
}

func (a *dynamoDBAdapter) TransactWriteItemsRaw(
	ctx context.Context,
	writes []appsyncbackend.DDBTransactWrite,
) error {
	items := make([]ddbsdktypes.TransactWriteItem, len(writes))

	for i := range writes {
		item, err := appsyncTransactWriteItem(&writes[i])
		if err != nil {
			return err
		}

		items[i] = item
	}

	_, err := a.db.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: items})

	return appsyncTransactError(err)
}

func appsyncTransactWriteItem(w *appsyncbackend.DDBTransactWrite) (ddbsdktypes.TransactWriteItem, error) {
	var out ddbsdktypes.TransactWriteItem

	key, err := ddbmodels.ToSDKItem(w.Key)
	if err != nil {
		return out, fmt.Errorf("appsync ddb adapter: marshal key: %w", err)
	}

	var (
		cond   *string
		names  map[string]string
		values map[string]ddbsdktypes.AttributeValue
	)

	if w.Condition != nil {
		if cond, names, values, err = appsyncExpr(w.Condition); err != nil {
			return out, err
		}
	}

	onFail := ddbsdktypes.ReturnValuesOnConditionCheckFailureNone
	if w.ReturnOnFailure {
		onFail = ddbsdktypes.ReturnValuesOnConditionCheckFailureAllOld
	}

	table := aws.String(w.Table)

	switch w.Operation {
	case "PutItem":
		item, iErr := ddbmodels.ToSDKItem(w.Item)
		if iErr != nil {
			return out, fmt.Errorf("appsync ddb adapter: marshal item: %w", iErr)
		}

		out.Put = &ddbsdktypes.Put{
			TableName: table, Item: item, ConditionExpression: cond, ExpressionAttributeNames: names,
			ExpressionAttributeValues: values, ReturnValuesOnConditionCheckFailure: onFail,
		}
	case "DeleteItem":
		out.Delete = &ddbsdktypes.Delete{
			TableName: table, Key: key, ConditionExpression: cond, ExpressionAttributeNames: names,
			ExpressionAttributeValues: values, ReturnValuesOnConditionCheckFailure: onFail,
		}
	case "ConditionCheck":
		out.ConditionCheck = &ddbsdktypes.ConditionCheck{
			TableName: table, Key: key, ConditionExpression: cond, ExpressionAttributeNames: names,
			ExpressionAttributeValues: values, ReturnValuesOnConditionCheckFailure: onFail,
		}
	default:
		upd, uErr := appsyncTransactUpdate(w, key, cond, names, values, onFail)
		if uErr != nil {
			return out, uErr
		}

		out.Update = upd
	}

	return out, nil
}

func appsyncTransactUpdate(
	w *appsyncbackend.DDBTransactWrite,
	key map[string]ddbsdktypes.AttributeValue,
	cond *string,
	names map[string]string,
	values map[string]ddbsdktypes.AttributeValue,
	onFail ddbsdktypes.ReturnValuesOnConditionCheckFailure,
) (*ddbsdktypes.Update, error) {
	allNames, allValues := maps.Clone(names), maps.Clone(values)
	if allNames == nil {
		allNames = map[string]string{}
	}

	if allValues == nil {
		allValues = map[string]ddbsdktypes.AttributeValue{}
	}

	maps.Copy(allNames, w.Update.Names)

	if len(w.Update.Values) > 0 {
		uv, err := ddbmodels.ToSDKItem(w.Update.Values)
		if err != nil {
			return nil, fmt.Errorf("appsync ddb adapter: marshal values: %w", err)
		}

		maps.Copy(allValues, uv)
	}

	upd := &ddbsdktypes.Update{
		TableName: aws.String(w.Table), Key: key, UpdateExpression: &w.Update.Expression,
		ConditionExpression: cond, ReturnValuesOnConditionCheckFailure: onFail,
	}

	if len(allNames) > 0 {
		upd.ExpressionAttributeNames = allNames
	}

	if len(allValues) > 0 {
		upd.ExpressionAttributeValues = allValues
	}

	return upd, nil
}

// appsyncTransactError maps a cancelled transaction to a DynamoDBError that
// carries its per-item cancellation reasons.
func appsyncTransactError(err error) error {
	var wireErr *ddbbackend.Error
	if !errors.As(err, &wireErr) || len(wireErr.CancellationReasons) == 0 {
		return appsyncDDBError(err)
	}

	mapped := appsyncDDBError(err)

	de, ok := mapped.(*appsyncbackend.DynamoDBError) //nolint:errorlint // appsyncDDBError returns the concrete type
	if !ok {
		return mapped
	}

	for _, r := range wireErr.CancellationReasons {
		c := appsyncbackend.DDBCancellation{Type: r.Code, Message: r.Message}

		if item, isMap := r.Item.(map[string]any); isMap {
			c.Item = item
		}

		de.Cancellations = append(de.Cancellations, c)
	}

	return de
}

func appsyncExpr(
	c *appsyncbackend.DDBExpression,
) (*string, map[string]string, map[string]ddbsdktypes.AttributeValue, error) {
	var values map[string]ddbsdktypes.AttributeValue

	if len(c.Values) > 0 {
		var err error
		if values, err = ddbmodels.ToSDKItem(c.Values); err != nil {
			return nil, nil, nil, fmt.Errorf("appsync ddb adapter: marshal values: %w", err)
		}
	}

	return &c.Expression, c.Names, values, nil
}

func appsyncQueryArgs(
	q *appsyncbackend.DDBQuery,
) (map[string]string, map[string]ddbsdktypes.AttributeValue, map[string]ddbsdktypes.AttributeValue, error) {
	var values, start map[string]ddbsdktypes.AttributeValue

	var err error

	if len(q.Values) > 0 {
		if values, err = ddbmodels.ToSDKItem(q.Values); err != nil {
			return nil, nil, nil, fmt.Errorf("appsync ddb adapter: marshal values: %w", err)
		}
	}

	if len(q.StartKey) > 0 {
		if start, err = ddbmodels.ToSDKItem(q.StartKey); err != nil {
			return nil, nil, nil, fmt.Errorf("appsync ddb adapter: marshal start key: %w", err)
		}
	}

	var names map[string]string
	if len(q.Names) > 0 {
		names = q.Names
	}

	return names, values, start, nil
}

func appsyncPage(
	items []map[string]ddbsdktypes.AttributeValue,
	last map[string]ddbsdktypes.AttributeValue,
	scanned int32,
) *appsyncbackend.DDBPage {
	page := &appsyncbackend.DDBPage{ScannedCount: int(scanned)}
	for _, it := range items {
		page.Items = append(page.Items, ddbmodels.FromSDKItem(it))
	}

	if len(last) > 0 {
		page.LastKey = ddbmodels.FromSDKItem(last)
	}

	return page
}

// appsyncDDBError maps a DynamoDB wire error to the typed error AppSync reports.
func appsyncDDBError(err error) error {
	var wireErr *ddbbackend.Error
	if !errors.As(err, &wireErr) {
		return err
	}

	code := wireErr.Type
	if i := strings.LastIndex(code, "#"); i >= 0 {
		code = code[i+1:]
	}

	return &appsyncbackend.DynamoDBError{Code: code, Message: wireErr.Message}
}

func (d *iotRuleDispatcher) InvokeLambda(
	ctx context.Context,
	functionARN string,
	payload []byte,
) error {
	if d.lambda == nil {
		return nil
	}

	_, _, err := d.lambda.InvokeFunction(
		ctx,
		functionARN,
		lambdabackend.InvocationTypeEvent,
		payload,
	)

	return err
}
