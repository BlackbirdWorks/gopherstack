package dax_test

import (
	"context"
	"testing"
	"time"

	daxv2 "github.com/aws/aws-dax-go-v2/dax"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	v2dynamodb "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	v2types "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ddb "github.com/blackbirdworks/gopherstack/services/dynamodb"
)

const v2Table = "tbl"

func v2Str(s string) v2types.AttributeValue { return &v2types.AttributeValueMemberS{Value: s} }

func v2Key(pk, sk string) map[string]v2types.AttributeValue {
	return map[string]v2types.AttributeValue{"pk": v2Str(pk), "sk": v2Str(sk)}
}

func newDaxV2Client(t *testing.T, endpoint string, opts ...func(*daxv2.Config)) *daxv2.Dax {
	t.Helper()

	cfg := daxv2.NewConfig(aws.Config{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("AKID", "SECRET", ""),
	}, endpoint)
	cfg.RequestTimeout = 5 * time.Second
	cfg.WriteRetries = 0
	cfg.ReadRetries = 0

	for _, o := range opts {
		o(&cfg)
	}

	client, err := daxv2.New(cfg)
	require.NoError(t, err, "daxv2.New")
	t.Cleanup(func() { _ = client.Close() })

	return client
}

func createV2Table(t *testing.T, db *ddb.InMemoryDB) {
	t.Helper()

	_, err := db.CreateTable(ddb.WithRegion(context.Background(), "us-east-1"), &v2dynamodb.CreateTableInput{
		TableName: aws.String(v2Table),
		KeySchema: []v2types.KeySchemaElement{
			{AttributeName: aws.String("pk"), KeyType: v2types.KeyTypeHash},
			{AttributeName: aws.String("sk"), KeyType: v2types.KeyTypeRange},
		},
		AttributeDefinitions: []v2types.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: v2types.ScalarAttributeTypeS},
			{AttributeName: aws.String("sk"), AttributeType: v2types.ScalarAttributeTypeS},
		},
		BillingMode: v2types.BillingModePayPerRequest,
	})
	require.NoError(t, err)
}

func v2DirectPut(t *testing.T, db *ddb.InMemoryDB, item map[string]v2types.AttributeValue) {
	t.Helper()

	_, err := db.PutItem(ddb.WithRegion(context.Background(), "us-east-1"), &v2dynamodb.PutItemInput{
		TableName: aws.String(v2Table), Item: item,
	})
	require.NoError(t, err)
}

func newV2Fixture(t *testing.T) (*daxv2.Dax, *ddb.InMemoryDB) {
	t.Helper()

	endpoint, db := newSharedFixture(t, "us-east-1")
	createV2Table(t, db)

	return newDaxV2Client(t, endpoint), db
}

func TestDataPlaneV2SharedStore(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		consistent bool
	}{
		{name: "eventually consistent"},
		{name: "consistent", consistent: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client, db := newV2Fixture(t)
			item := v2Key("a", "m")
			item["v"] = v2Str("direct")
			v2DirectPut(t, db, item)

			out, err := client.BatchGetItem(t.Context(), &v2dynamodb.BatchGetItemInput{
				RequestItems: map[string]v2types.KeysAndAttributes{
					v2Table: {
						Keys:           []map[string]v2types.AttributeValue{v2Key("a", "m")},
						ConsistentRead: aws.Bool(tt.consistent),
					},
				},
			})
			require.NoError(t, err)
			require.Len(t, out.Responses[v2Table], 1)
			assert.Equal(t, "direct", out.Responses[v2Table][0]["v"].(*v2types.AttributeValueMemberS).Value)

			got, err := client.GetItem(t.Context(), &v2dynamodb.GetItemInput{
				TableName: aws.String(v2Table), Key: v2Key("a", "m"), ConsistentRead: aws.Bool(tt.consistent),
			})
			require.NoError(t, err)
			assert.Equal(t, "direct", got.Item["v"].(*v2types.AttributeValueMemberS).Value)
		})
	}
}

func TestDataPlaneV2Operations(t *testing.T) {
	t.Parallel()

	nVal := &v2types.AttributeValueMemberN{Value: "42"}
	seeded := func() map[string]v2types.AttributeValue {
		item := v2Key("p", "1")
		item["n"] = nVal

		return item
	}

	tests := []struct {
		run  func(t *testing.T, c *daxv2.Dax, db *ddb.InMemoryDB)
		name string
	}{
		{name: "put get", run: func(t *testing.T, c *daxv2.Dax, _ *ddb.InMemoryDB) {
			t.Helper()

			_, err := c.PutItem(t.Context(), &v2dynamodb.PutItemInput{TableName: aws.String(v2Table), Item: seeded()})
			require.NoError(t, err)

			out, err := c.GetItem(
				t.Context(),
				&v2dynamodb.GetItemInput{TableName: aws.String(v2Table), Key: v2Key("p", "1")},
			)
			require.NoError(t, err)
			assert.Equal(t, "42", out.Item["n"].(*v2types.AttributeValueMemberN).Value)
		}},
		{name: "update", run: func(t *testing.T, c *daxv2.Dax, db *ddb.InMemoryDB) {
			t.Helper()

			v2DirectPut(t, db, seeded())

			out, err := c.UpdateItem(t.Context(), &v2dynamodb.UpdateItemInput{
				TableName:                aws.String(v2Table),
				Key:                      v2Key("p", "1"),
				UpdateExpression:         aws.String("SET #n = #n + :one"),
				ExpressionAttributeNames: map[string]string{"#n": "n"},
				ExpressionAttributeValues: map[string]v2types.AttributeValue{
					":one": &v2types.AttributeValueMemberN{Value: "1"},
				},
				ReturnValues: v2types.ReturnValueAllNew,
			})
			require.NoError(t, err)
			assert.Equal(t, "43", out.Attributes["n"].(*v2types.AttributeValueMemberN).Value)
		}},
		{name: "query scan", run: func(t *testing.T, c *daxv2.Dax, db *ddb.InMemoryDB) {
			t.Helper()

			v2DirectPut(t, db, v2Key("p", "1"))
			v2DirectPut(t, db, v2Key("p", "2"))

			q, err := c.Query(t.Context(), &v2dynamodb.QueryInput{
				TableName:                 aws.String(v2Table),
				KeyConditionExpression:    aws.String("pk = :p"),
				ExpressionAttributeValues: map[string]v2types.AttributeValue{":p": v2Str("p")},
			})
			require.NoError(t, err)
			assert.Len(t, q.Items, 2)

			s, err := c.Scan(t.Context(), &v2dynamodb.ScanInput{TableName: aws.String(v2Table)})
			require.NoError(t, err)
			assert.Len(t, s.Items, 2)
		}},
		{name: "batch write", run: func(t *testing.T, c *daxv2.Dax, db *ddb.InMemoryDB) {
			t.Helper()

			v2DirectPut(t, db, v2Key("b", "2"))

			_, err := c.BatchWriteItem(t.Context(), &v2dynamodb.BatchWriteItemInput{
				RequestItems: map[string][]v2types.WriteRequest{v2Table: {
					{PutRequest: &v2types.PutRequest{Item: v2Key("b", "1")}},
					{DeleteRequest: &v2types.DeleteRequest{Key: v2Key("b", "2")}},
				}},
			})
			require.NoError(t, err)

			out, err := c.Scan(t.Context(), &v2dynamodb.ScanInput{TableName: aws.String(v2Table)})
			require.NoError(t, err)
			require.Len(t, out.Items, 1)
		}},
		{name: "transact write and get", run: func(t *testing.T, c *daxv2.Dax, db *ddb.InMemoryDB) {
			t.Helper()

			v2DirectPut(t, db, v2Key("b", "2"))

			_, err := c.TransactWriteItems(t.Context(), &v2dynamodb.TransactWriteItemsInput{
				TransactItems: []v2types.TransactWriteItem{
					{Put: &v2types.Put{TableName: aws.String(v2Table), Item: v2Key("t", "1")}},
					{Delete: &v2types.Delete{TableName: aws.String(v2Table), Key: v2Key("b", "2")}},
				},
			})
			require.NoError(t, err)

			out, err := c.TransactGetItems(t.Context(), &v2dynamodb.TransactGetItemsInput{
				TransactItems: []v2types.TransactGetItem{
					{Get: &v2types.Get{TableName: aws.String(v2Table), Key: v2Key("t", "1")}},
					{Get: &v2types.Get{TableName: aws.String(v2Table), Key: v2Key("b", "2")}},
				},
			})
			require.NoError(t, err)
			require.Len(t, out.Responses, 2)
			assert.NotEmpty(t, out.Responses[0].Item)
			assert.Empty(t, out.Responses[1].Item)
		}},
		{name: "delete", run: func(t *testing.T, c *daxv2.Dax, db *ddb.InMemoryDB) {
			t.Helper()

			v2DirectPut(t, db, seeded())

			_, err := c.DeleteItem(
				t.Context(),
				&v2dynamodb.DeleteItemInput{TableName: aws.String(v2Table), Key: v2Key("p", "1")},
			)
			require.NoError(t, err)

			out, err := c.GetItem(
				t.Context(),
				&v2dynamodb.GetItemInput{TableName: aws.String(v2Table), Key: v2Key("p", "1")},
			)
			require.NoError(t, err)
			assert.Empty(t, out.Item)
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client, db := newV2Fixture(t)
			tt.run(t, client, db)
		})
	}
}

func TestDataPlaneV2Errors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		run  func(c *daxv2.Dax, ctx context.Context) error
		want func(t *testing.T, err error)
		name string
	}{
		{
			name: "table not found",
			run: func(c *daxv2.Dax, ctx context.Context) error {
				_, err := c.GetItem(ctx, &v2dynamodb.GetItemInput{TableName: aws.String("nope"), Key: v2Key("a", "b")})

				return err
			},
			want: func(t *testing.T, err error) {
				t.Helper()

				var nf *v2types.ResourceNotFoundException
				require.ErrorAs(t, err, &nf)
			},
		},
		{
			name: "conditional check failed",
			run: func(c *daxv2.Dax, ctx context.Context) error {
				_, err := c.PutItem(ctx, &v2dynamodb.PutItemInput{
					TableName: aws.String(v2Table), Item: v2Key("e", "1"),
					ConditionExpression: aws.String("attribute_not_exists(pk)"),
				})

				return err
			},
			want: func(t *testing.T, err error) {
				t.Helper()

				var cc *v2types.ConditionalCheckFailedException
				require.ErrorAs(t, err, &cc)
			},
		},
		{
			name: "transaction canceled",
			run: func(c *daxv2.Dax, ctx context.Context) error {
				_, err := c.TransactWriteItems(ctx, &v2dynamodb.TransactWriteItemsInput{
					TransactItems: []v2types.TransactWriteItem{
						{ConditionCheck: &v2types.ConditionCheck{
							TableName: aws.String(v2Table), Key: v2Key("e", "1"),
							ConditionExpression: aws.String("attribute_not_exists(pk)"),
						}},
						{Put: &v2types.Put{TableName: aws.String(v2Table), Item: v2Key("e", "new")}},
					},
				})

				return err
			},
			want: func(t *testing.T, err error) {
				t.Helper()

				var tc *v2types.TransactionCanceledException
				require.ErrorAs(t, err, &tc)
				require.Len(t, tc.CancellationReasons, 2)
				assert.Equal(t, "ConditionalCheckFailed", aws.ToString(tc.CancellationReasons[0].Code))
				assert.Equal(t, "None", aws.ToString(tc.CancellationReasons[1].Code))
			},
		},
		{
			name: "validation",
			run: func(c *daxv2.Dax, ctx context.Context) error {
				_, err := c.UpdateItem(ctx, &v2dynamodb.UpdateItemInput{
					TableName:                aws.String(v2Table),
					Key:                      v2Key("e", "1"),
					UpdateExpression:         aws.String("ADD #k :one"),
					ExpressionAttributeNames: map[string]string{"#k": "pk"},
					ExpressionAttributeValues: map[string]v2types.AttributeValue{
						":one": &v2types.AttributeValueMemberN{Value: "1"},
					},
				})

				return err
			},
			want: func(t *testing.T, err error) {
				t.Helper()

				var api smithy.APIError
				require.ErrorAs(t, err, &api)
				assert.Equal(t, "ValidationException", api.ErrorCode())
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client, db := newV2Fixture(t)
			v2DirectPut(t, db, v2Key("e", "1"))
			tt.want(t, tt.run(client, t.Context()))
		})
	}
}

func TestDataPlaneV2RouteManager(t *testing.T) {
	t.Parallel()

	endpoint, db := newSharedFixture(t, "us-east-1")
	createV2Table(t, db)

	client := newDaxV2Client(t, endpoint, func(c *daxv2.Config) {
		c.RouteManagerEnabled = true
		c.ClientHealthCheckInterval = 10 * time.Millisecond
	})

	for range 3 {
		_, err := client.PutItem(
			t.Context(),
			&v2dynamodb.PutItemInput{TableName: aws.String(v2Table), Item: v2Key("r", "1")},
		)
		require.NoError(t, err)
	}
}
