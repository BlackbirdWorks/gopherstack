package integration_test

import (
	"context"
	"maps"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIntegration_DDB_UpdateItem(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)
	client := createDynamoDBClient(t)

	type testCase struct {
		setup  func(t *testing.T, ctx context.Context, tableName string)
		input  func(tableName string) *dynamodb.UpdateItemInput
		verify func(t *testing.T, out *dynamodb.UpdateItemOutput)
		name   string
	}

	tests := []testCase{
		{
			name: "UpdateItem_Set_NewItem",
			input: func(tableName string) *dynamodb.UpdateItemInput {
				return &dynamodb.UpdateItemInput{
					TableName: aws.String(tableName),
					Key: map[string]types.AttributeValue{
						"pk": &types.AttributeValueMemberS{Value: "item1"},
					},
					UpdateExpression: aws.String("SET val = :v"),
					ExpressionAttributeValues: map[string]types.AttributeValue{
						":v": &types.AttributeValueMemberS{Value: "new_value"},
					},
					ReturnValues: types.ReturnValueAllNew,
				}
			},
			verify: func(t *testing.T, out *dynamodb.UpdateItemOutput) {
				t.Helper()
				require.NotNil(t, out.Attributes)
				AssertItem(t, out.Attributes, map[string]any{"pk": "item1", "val": "new_value"})
			},
		},
		{
			name: "UpdateItem_Set_ExistingItem",
			setup: func(t *testing.T, ctx context.Context, tableName string) {
				t.Helper()
				_, err := client.PutItem(ctx, &dynamodb.PutItemInput{
					TableName: aws.String(tableName),
					Item: map[string]types.AttributeValue{
						"pk":  &types.AttributeValueMemberS{Value: "item2"},
						"val": &types.AttributeValueMemberS{Value: "original"},
					},
				})
				require.NoError(t, err)
			},
			input: func(tableName string) *dynamodb.UpdateItemInput {
				return &dynamodb.UpdateItemInput{
					TableName: aws.String(tableName),
					Key: map[string]types.AttributeValue{
						"pk": &types.AttributeValueMemberS{Value: "item2"},
					},
					UpdateExpression: aws.String("SET val = :v"),
					ExpressionAttributeValues: map[string]types.AttributeValue{
						":v": &types.AttributeValueMemberS{Value: "updated"},
					},
					ReturnValues: types.ReturnValueAllOld,
				}
			},
			verify: func(t *testing.T, out *dynamodb.UpdateItemOutput) {
				t.Helper()
				require.NotNil(t, out.Attributes)
				AssertItem(t, out.Attributes, map[string]any{"pk": "item2", "val": "original"})
			},
		},
		{
			name: "UpdateItem_ReturnValue_UpdatedNew",
			setup: func(t *testing.T, ctx context.Context, tableName string) {
				t.Helper()
				_, err := client.PutItem(ctx, &dynamodb.PutItemInput{
					TableName: aws.String(tableName),
					Item: map[string]types.AttributeValue{
						"pk":    &types.AttributeValueMemberS{Value: "item3"},
						"other": &types.AttributeValueMemberS{Value: "stay"},
						"val":   &types.AttributeValueMemberS{Value: "original"},
					},
				})
				require.NoError(t, err)
			},
			input: func(tableName string) *dynamodb.UpdateItemInput {
				return &dynamodb.UpdateItemInput{
					TableName: aws.String(tableName),
					Key: map[string]types.AttributeValue{
						"pk": &types.AttributeValueMemberS{Value: "item3"},
					},
					UpdateExpression: aws.String("SET val = :v"),
					ExpressionAttributeValues: map[string]types.AttributeValue{
						":v": &types.AttributeValueMemberS{Value: "updated"},
					},
					ReturnValues: types.ReturnValueUpdatedNew,
				}
			},
			verify: func(t *testing.T, out *dynamodb.UpdateItemOutput) {
				t.Helper()
				require.NotNil(t, out.Attributes)
				// Should only contain the updated field
				AssertItem(t, out.Attributes, map[string]any{"val": "updated"})
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tableName := "UpdateItemTestTable-" + uuid.NewString()
			ctx := t.Context()

			_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
				TableName: aws.String(tableName),
				AttributeDefinitions: []types.AttributeDefinition{
					{AttributeName: aws.String("pk"), AttributeType: types.ScalarAttributeTypeS},
				},
				KeySchema: []types.KeySchemaElement{
					{AttributeName: aws.String("pk"), KeyType: types.KeyTypeHash},
				},
				ProvisionedThroughput: &types.ProvisionedThroughput{
					ReadCapacityUnits:  aws.Int64(5),
					WriteCapacityUnits: aws.Int64(5),
				},
			})
			require.NoError(t, err)

			t.Cleanup(func() {
				_, dErr := client.DeleteTable(context.Background(), &dynamodb.DeleteTableInput{
					TableName: aws.String(tableName),
				})
				assert.NoError(t, dErr)
			})

			waitForDDBTableActive(t, client, tableName)

			if tt.setup != nil {
				tt.setup(t, ctx, tableName)
			}

			out, err := client.UpdateItem(ctx, tt.input(tableName))
			require.NoError(t, err)

			if tt.verify != nil {
				tt.verify(t, out)
			}
		})
	}
}

func TestIntegration_DDB_UpdateItem_AddDeleteActions(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)
	client := createDynamoDBClient(t)

	tests := []struct {
		stored     map[string]types.AttributeValue
		values     map[string]types.AttributeValue
		name       string
		expression string
		wantErrMsg string
		absent     string
	}{
		{
			name:       "add number to string",
			stored:     map[string]types.AttributeValue{"v": &types.AttributeValueMemberS{Value: "5"}},
			expression: "ADD v :one",
			values:     map[string]types.AttributeValue{":one": &types.AttributeValueMemberN{Value: "1"}},
			wantErrMsg: "An operand in the update expression has an incorrect data type",
		},
		{
			name: "delete all set members",
			stored: map[string]types.AttributeValue{
				"ids": &types.AttributeValueMemberSS{Value: []string{"a", "b"}},
			},
			expression: "DELETE ids :ids",
			values: map[string]types.AttributeValue{
				":ids": &types.AttributeValueMemberSS{Value: []string{"a", "b"}},
			},
			absent: "ids",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tableName := "UpdateAddDelete-" + uuid.NewString()
			ctx := t.Context()

			_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
				TableName: aws.String(tableName),
				AttributeDefinitions: []types.AttributeDefinition{
					{AttributeName: aws.String("pk"), AttributeType: types.ScalarAttributeTypeS},
				},
				KeySchema: []types.KeySchemaElement{
					{AttributeName: aws.String("pk"), KeyType: types.KeyTypeHash},
				},
				BillingMode: types.BillingModePayPerRequest,
			})
			require.NoError(t, err)
			t.Cleanup(func() {
				_, dErr := client.DeleteTable(context.Background(), &dynamodb.DeleteTableInput{
					TableName: aws.String(tableName),
				})
				assert.NoError(t, dErr)
			})
			waitForDDBTableActive(t, client, tableName)

			key := map[string]types.AttributeValue{"pk": &types.AttributeValueMemberS{Value: "k"}}
			item := map[string]types.AttributeValue{"pk": key["pk"]}
			maps.Copy(item, tt.stored)
			_, err = client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(tableName), Item: item})
			require.NoError(t, err)

			_, err = client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName:                 aws.String(tableName),
				Key:                       key,
				UpdateExpression:          aws.String(tt.expression),
				ExpressionAttributeValues: tt.values,
			})

			got, gErr := client.GetItem(ctx, &dynamodb.GetItemInput{
				TableName: aws.String(tableName), Key: key, ConsistentRead: aws.Bool(true),
			})
			require.NoError(t, gErr)

			if tt.wantErrMsg != "" {
				var apiErr smithy.APIError
				require.ErrorAs(t, err, &apiErr)
				assert.Equal(t, "ValidationException", apiErr.ErrorCode())
				assert.Equal(t, tt.wantErrMsg, apiErr.ErrorMessage())
				assert.Equal(t, item, got.Item)

				return
			}

			require.NoError(t, err)
			assert.Contains(t, got.Item, "pk")
			assert.NotContains(t, got.Item, tt.absent)
		})
	}
}

func TestIntegration_DDB_TransactWrite_UpdateEvalValidationError(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)
	client := createDynamoDBClient(t)

	tests := []struct {
		name    string
		failIdx int
	}{
		{name: "fail at index 0", failIdx: 0},
		{name: "fail at index 1", failIdx: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tableName := "TxnUpdateEval-" + uuid.NewString()
			ctx := t.Context()

			_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
				TableName: aws.String(tableName),
				AttributeDefinitions: []types.AttributeDefinition{
					{AttributeName: aws.String("pk"), AttributeType: types.ScalarAttributeTypeS},
				},
				KeySchema: []types.KeySchemaElement{
					{AttributeName: aws.String("pk"), KeyType: types.KeyTypeHash},
				},
				BillingMode: types.BillingModePayPerRequest,
			})
			require.NoError(t, err)
			t.Cleanup(func() {
				_, dErr := client.DeleteTable(context.Background(), &dynamodb.DeleteTableInput{
					TableName: aws.String(tableName),
				})
				assert.NoError(t, dErr)
			})
			waitForDDBTableActive(t, client, tableName)

			keys := []map[string]types.AttributeValue{
				{"pk": &types.AttributeValueMemberS{Value: "a"}},
				{"pk": &types.AttributeValueMemberS{Value: "b"}},
			}
			for _, k := range keys {
				_, err = client.PutItem(ctx, &dynamodb.PutItemInput{
					TableName: aws.String(tableName),
					Item: map[string]types.AttributeValue{
						"pk":      k["pk"],
						"version": &types.AttributeValueMemberS{Value: "9007199254740993"},
					},
				})
				require.NoError(t, err)
			}

			items := make([]types.TransactWriteItem, 2)
			for i, k := range keys {
				upd := &types.Update{
					TableName:        aws.String(tableName),
					Key:              k,
					UpdateExpression: aws.String("SET extra = :o"),
					ExpressionAttributeValues: map[string]types.AttributeValue{
						":o": &types.AttributeValueMemberS{Value: "x"},
					},
				}
				if i == tt.failIdx {
					upd.UpdateExpression = aws.String("ADD #v :one")
					upd.ExpressionAttributeNames = map[string]string{"#v": "version"}
					upd.ExpressionAttributeValues = map[string]types.AttributeValue{
						":one": &types.AttributeValueMemberN{Value: "1"},
					}
				}
				items[i] = types.TransactWriteItem{Update: upd}
			}

			_, err = client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: items})

			var tce *types.TransactionCanceledException
			require.ErrorAs(t, err, &tce)
			require.Len(t, tce.CancellationReasons, 2)

			for i, r := range tce.CancellationReasons {
				if i == tt.failIdx {
					assert.Equal(t, "ValidationError", aws.ToString(r.Code))
					assert.Equal(t, "An operand in the update expression has an incorrect data type",
						aws.ToString(r.Message))

					continue
				}
				assert.Equal(t, "None", aws.ToString(r.Code))
			}

			for _, k := range keys {
				got, gErr := client.GetItem(ctx, &dynamodb.GetItemInput{
					TableName: aws.String(tableName), Key: k, ConsistentRead: aws.Bool(true),
				})
				require.NoError(t, gErr)
				assert.NotContains(t, got.Item, "extra")
				assert.Equal(t, &types.AttributeValueMemberS{Value: "9007199254740993"}, got.Item["version"])
			}
		})
	}
}
