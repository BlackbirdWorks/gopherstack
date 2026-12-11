package integration_test

// aws-dax-go is built on aws-sdk-go v1 and AWS ships no v2 DAX client, so the
// v1 imports below are deliberate.

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	daxgo "github.com/aws/aws-dax-go/dax"
	"github.com/aws/aws-sdk-go-v2/aws"
	daxsdk "github.com/aws/aws-sdk-go-v2/service/dax"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	v1creds "github.com/aws/aws-sdk-go/aws/credentials"     //nolint:staticcheck // SA1019: aws-dax-go is v1-only.
	v1dynamodb "github.com/aws/aws-sdk-go/service/dynamodb" //nolint:staticcheck // SA1019: aws-dax-go is v1-only.
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newIntegDaxDataClient(t *testing.T) *daxgo.Dax {
	t.Helper()

	addr := daxDataPlaneAddr

	cfg := daxgo.DefaultConfig()
	cfg.HostPorts = []string{addr}
	cfg.Region = "us-east-1"
	cfg.Credentials = v1creds.NewStaticCredentials("test", "test", "")
	cfg.RequestTimeout = 10 * time.Second
	cfg.WriteRetries = 0
	// Endpoint discovery advertises the container-internal 127.0.0.1:8111,
	// unreachable under a random host-port mapping, so route every dial to the mapped address.
	cfg.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		var d net.Dialer

		return d.DialContext(ctx, network, strings.TrimPrefix(addr, "dax://"))
	}
	cfg.ReadRetries = 0

	client, err := daxgo.New(cfg)
	require.NoError(t, err, "daxgo.New")
	t.Cleanup(func() { _ = client.Close() })

	return client
}

func daxStr(v string) *v1dynamodb.AttributeValue { return &v1dynamodb.AttributeValue{S: aws.String(v)} }

func daxKey(sk string) map[string]*v1dynamodb.AttributeValue {
	return map[string]*v1dynamodb.AttributeValue{"pk": daxStr("p"), "sk": daxStr(sk)}
}

// TestIntegration_DAX_DataPlane drives DynamoDB through the real aws-dax-go
// client against the container's data-plane listener. It is not parallel:
// aws-dax-go's expression parser cache is not goroutine-safe.
func TestIntegration_DAX_DataPlane(t *testing.T) {
	dumpContainerLogsOnFailure(t)

	if daxDataPlaneAddr == "" {
		t.Skip("DAX data-plane port not mapped")
	}

	ctx := t.Context()
	suffix := uuid.NewString()
	table := "dax-dp-" + suffix
	clusterName := "dax-dp-" + suffix[:8]
	ddbClient := createDynamoDBClient(t)
	ctrl := createDAXClient(t)

	_, err := ddbClient.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName: aws.String(table),
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("pk"), KeyType: types.KeyTypeHash},
			{AttributeName: aws.String("sk"), KeyType: types.KeyTypeRange},
		},
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("sk"), AttributeType: types.ScalarAttributeTypeS},
		},
		BillingMode: types.BillingModePayPerRequest,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		cctx, cancel := cleanupContext(t)
		defer cancel()

		_, _ = ddbClient.DeleteTable(cctx, &dynamodb.DeleteTableInput{TableName: aws.String(table)})
	})
	waitForDDBTableActive(t, ddbClient, table)

	_, err = ddbClient.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(table),
		Item: map[string]types.AttributeValue{
			"pk":      &types.AttributeValueMemberS{Value: "p"},
			"sk":      &types.AttributeValueMemberS{Value: "ddb"},
			"version": &types.AttributeValueMemberS{Value: "9007199254740993"},
			"ids":     &types.AttributeValueMemberSS{Value: []string{"a", "b"}},
		},
	})
	require.NoError(t, err)

	_, err = ctrl.CreateCluster(ctx, &daxsdk.CreateClusterInput{
		ClusterName:       aws.String(clusterName),
		NodeType:          aws.String("dax.t3.small"),
		ReplicationFactor: 1,
		IamRoleArn:        aws.String("arn:aws:iam::000000000000:role/dax-role"),
	})
	require.NoError(t, err, "CreateCluster")
	t.Cleanup(func() {
		cctx, cancel := cleanupContext(t)
		defer cancel()

		_, _ = ctrl.DeleteCluster(cctx, &daxsdk.DeleteClusterInput{ClusterName: aws.String(clusterName)})
	})

	var discovery string

	require.Eventually(t, func() bool {
		out, descErr := ctrl.DescribeClusters(ctx, &daxsdk.DescribeClustersInput{
			ClusterNames: []string{clusterName},
		})
		if descErr != nil || len(out.Clusters) != 1 {
			return false
		}

		c := out.Clusters[0]
		if aws.ToString(c.Status) != "available" || c.ClusterDiscoveryEndpoint == nil {
			return false
		}

		discovery = aws.ToString(c.ClusterDiscoveryEndpoint.Address)

		return true
	}, 30*time.Second, 100*time.Millisecond, "cluster should become available")
	require.NotEmpty(t, discovery)

	// The advertised discovery endpoint is a synthetic hostname, not dialable from the host.
	dax := newIntegDaxDataClient(t)
	getDDB := func(sk string) map[string]types.AttributeValue {
		out, getErr := ddbClient.GetItem(ctx, &dynamodb.GetItemInput{
			TableName: aws.String(table),
			Key: map[string]types.AttributeValue{
				"pk": &types.AttributeValueMemberS{Value: "p"},
				"sk": &types.AttributeValueMemberS{Value: sk},
			},
			ConsistentRead: aws.Bool(true),
		})
		require.NoError(t, getErr)

		return out.Item
	}

	t.Run("get_item_written_via_dynamodb", func(t *testing.T) {
		out, getErr := dax.GetItem(&v1dynamodb.GetItemInput{TableName: aws.String(table), Key: daxKey("ddb")})
		require.NoError(t, getErr)
		require.NotNil(t, out.Item["version"])
		assert.Equal(t, "9007199254740993", aws.ToString(out.Item["version"].S))
	})

	t.Run("put_item_via_dax_visible_in_dynamodb", func(t *testing.T) {
		item := daxKey("dax")
		item["from"] = daxStr("dax")
		_, putErr := dax.PutItem(&v1dynamodb.PutItemInput{TableName: aws.String(table), Item: item})
		require.NoError(t, putErr)

		got := getDDB("dax")
		require.Contains(t, got, "from")
		assert.Equal(t, "dax", got["from"].(*types.AttributeValueMemberS).Value)
	})

	t.Run("query_and_scan", func(t *testing.T) {
		q, qErr := dax.Query(&v1dynamodb.QueryInput{
			TableName:                 aws.String(table),
			KeyConditionExpression:    aws.String("pk = :p"),
			ExpressionAttributeValues: map[string]*v1dynamodb.AttributeValue{":p": daxStr("p")},
		})
		require.NoError(t, qErr)
		assert.Len(t, q.Items, 2)

		s, sErr := dax.Scan(&v1dynamodb.ScanInput{TableName: aws.String(table)})
		require.NoError(t, sErr)
		assert.Len(t, s.Items, 2)
	})

	t.Run("update_add_on_string_attribute_fails", func(t *testing.T) {
		_, upErr := dax.UpdateItem(&v1dynamodb.UpdateItemInput{
			TableName:                aws.String(table),
			Key:                      daxKey("ddb"),
			UpdateExpression:         aws.String("ADD #v :one"),
			ExpressionAttributeNames: map[string]*string{"#v": aws.String("version")},
			ExpressionAttributeValues: map[string]*v1dynamodb.AttributeValue{
				":one": {N: aws.String("1")},
			},
		})
		require.Error(t, upErr)
		assert.Contains(t, upErr.Error(), "ValidationException")
		assert.Contains(t, upErr.Error(), "An operand in the update expression has an incorrect data type")

		got := getDDB("ddb")
		assert.Equal(t, "9007199254740993", got["version"].(*types.AttributeValueMemberS).Value)
	})

	t.Run("transact_write_cancellation_reasons", func(t *testing.T) {
		var tce *v1dynamodb.TransactionCanceledException

		_, txErr := dax.TransactWriteItems(&v1dynamodb.TransactWriteItemsInput{
			TransactItems: []*v1dynamodb.TransactWriteItem{
				{ConditionCheck: &v1dynamodb.ConditionCheck{
					TableName:           aws.String(table),
					Key:                 daxKey("ddb"),
					ConditionExpression: aws.String("attribute_not_exists(pk)"),
				}},
				{Put: &v1dynamodb.Put{TableName: aws.String(table), Item: daxKey("txn-new")}},
			},
		})
		require.ErrorAs(t, txErr, &tce)
		require.Len(t, tce.CancellationReasons, 2)
		assert.Equal(t, "ConditionalCheckFailed", aws.ToString(tce.CancellationReasons[0].Code))
		assert.Equal(t, "None", aws.ToString(tce.CancellationReasons[1].Code))
		assert.Empty(t, getDDB("txn-new"))

		_, txErr = dax.TransactWriteItems(&v1dynamodb.TransactWriteItemsInput{
			TransactItems: []*v1dynamodb.TransactWriteItem{{Update: &v1dynamodb.Update{
				TableName:                aws.String(table),
				Key:                      daxKey("ddb"),
				UpdateExpression:         aws.String("ADD #v :one"),
				ExpressionAttributeNames: map[string]*string{"#v": aws.String("version")},
				ExpressionAttributeValues: map[string]*v1dynamodb.AttributeValue{
					":one": {N: aws.String("1")},
				},
			}}},
		})
		require.ErrorAs(t, txErr, &tce)
		require.Len(t, tce.CancellationReasons, 1)
		assert.Equal(t, "ValidationError", aws.ToString(tce.CancellationReasons[0].Code))
		assert.Equal(t, "An operand in the update expression has an incorrect data type",
			aws.ToString(tce.CancellationReasons[0].Message))
		assert.Equal(t, "9007199254740993", getDDB("ddb")["version"].(*types.AttributeValueMemberS).Value)
	})

	t.Run("update_delete_all_set_members", func(t *testing.T) {
		_, upErr := dax.UpdateItem(&v1dynamodb.UpdateItemInput{
			TableName:        aws.String(table),
			Key:              daxKey("ddb"),
			UpdateExpression: aws.String("DELETE ids :ids"),
			ExpressionAttributeValues: map[string]*v1dynamodb.AttributeValue{
				":ids": {SS: []*string{aws.String("a"), aws.String("b")}},
			},
		})
		require.NoError(t, upErr)

		got := getDDB("ddb")
		assert.NotContains(t, got, "ids")
		assert.Contains(t, got, "version")
	})

	t.Run("delete_item_via_dax", func(t *testing.T) {
		_, delErr := dax.DeleteItem(&v1dynamodb.DeleteItemInput{TableName: aws.String(table), Key: daxKey("dax")})
		require.NoError(t, delErr)
		assert.Empty(t, getDDB("dax"))
	})
}
