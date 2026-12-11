package integration_test

import (
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIntegration_DDB_GSIKeySize(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)
	client := createDynamoDBClient(t)

	tests := []struct {
		name     string
		midBytes int
		wantErr  bool
	}{
		{name: "at limit", midBytes: 1024},
		{name: "one over", midBytes: 1025, wantErr: true},
		{name: "far over", midBytes: 1500, wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			table := "keysize-" + uuid.NewString()[:8]
			s := func(n string) types.AttributeDefinition {
				return types.AttributeDefinition{
					AttributeName: aws.String(n),
					AttributeType: types.ScalarAttributeTypeS,
				}
			}
			ks := func(n string, kt types.KeyType) types.KeySchemaElement {
				return types.KeySchemaElement{AttributeName: aws.String(n), KeyType: kt}
			}

			_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
				TableName:            aws.String(table),
				BillingMode:          types.BillingModePayPerRequest,
				AttributeDefinitions: []types.AttributeDefinition{s("pk"), s("sk"), s("seg"), s("mid")},
				KeySchema: []types.KeySchemaElement{
					ks("pk", types.KeyTypeHash),
					ks("sk", types.KeyTypeRange),
				},
				GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{{
					IndexName:  aws.String("members_idx"),
					KeySchema:  []types.KeySchemaElement{ks("seg", types.KeyTypeHash), ks("mid", types.KeyTypeRange)},
					Projection: &types.Projection{ProjectionType: types.ProjectionTypeKeysOnly},
				}},
			})
			require.NoError(t, err)

			mid := strings.Repeat("k", tc.midBytes)
			_, err = client.PutItem(ctx, &dynamodb.PutItemInput{
				TableName: aws.String(table),
				Item: map[string]types.AttributeValue{
					"pk":  &types.AttributeValueMemberS{Value: "s1#probe#" + mid},
					"sk":  &types.AttributeValueMemberS{Value: "m"},
					"seg": &types.AttributeValueMemberS{Value: "s1#probe"},
					"mid": &types.AttributeValueMemberS{Value: mid},
				},
			})

			if tc.wantErr {
				require.Error(t, err)
				assert.Equal(t, "ValidationException", awsErrorCode(err))

				return
			}

			require.NoError(t, err)

			out, err := client.Query(ctx, &dynamodb.QueryInput{
				TableName:              aws.String(table),
				IndexName:              aws.String("members_idx"),
				KeyConditionExpression: aws.String("seg = :s"),
				ExpressionAttributeValues: map[string]types.AttributeValue{
					":s": &types.AttributeValueMemberS{Value: "s1#probe"},
				},
			})
			require.NoError(t, err)
			assert.Len(t, out.Items, 1)
		})
	}
}

func TestIntegration_DDB_EmptyIndexKey(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)
	client := createDynamoDBClient(t)

	tests := []struct {
		name    string
		val     types.AttributeValue
		wantMsg string
	}{
		{
			name: "empty string",
			val:  &types.AttributeValueMemberS{Value: ""},
			wantMsg: "A value specified for a secondary index key is not supported. " +
				"The AttributeValue for a key attribute cannot contain an empty string value. " +
				"IndexName: gk_idx, IndexKey: gk",
		},
		{name: "non-empty", val: &types.AttributeValueMemberS{Value: "x"}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			table := "emptyidx-" + uuid.NewString()[:8]
			s := func(n string) types.AttributeDefinition {
				return types.AttributeDefinition{
					AttributeName: aws.String(n),
					AttributeType: types.ScalarAttributeTypeS,
				}
			}

			_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
				TableName:            aws.String(table),
				BillingMode:          types.BillingModePayPerRequest,
				AttributeDefinitions: []types.AttributeDefinition{s("pk"), s("gk")},
				KeySchema: []types.KeySchemaElement{
					{AttributeName: aws.String("pk"), KeyType: types.KeyTypeHash},
				},
				GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{{
					IndexName:  aws.String("gk_idx"),
					KeySchema:  []types.KeySchemaElement{{AttributeName: aws.String("gk"), KeyType: types.KeyTypeHash}},
					Projection: &types.Projection{ProjectionType: types.ProjectionTypeKeysOnly},
				}},
			})
			require.NoError(t, err)

			_, err = client.PutItem(ctx, &dynamodb.PutItemInput{
				TableName: aws.String(table),
				Item: map[string]types.AttributeValue{
					"pk": &types.AttributeValueMemberS{Value: "a"},
					"gk": tc.val,
				},
			})

			if tc.wantMsg == "" {
				require.NoError(t, err)

				return
			}

			require.Error(t, err)
			assert.Equal(t, "ValidationException", awsErrorCode(err))
			assert.Contains(t, err.Error(), tc.wantMsg)
		})
	}
}

func TestIntegration_DDB_TransactWriteConditionCancelMessage(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)
	client := createDynamoDBClient(t)

	ctx := t.Context()
	table := "txcancel-" + uuid.NewString()[:8]

	_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:   aws.String(table),
		BillingMode: types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: types.ScalarAttributeTypeS},
		},
		KeySchema: []types.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: types.KeyTypeHash}},
	})
	require.NoError(t, err)

	pk := func(v string) map[string]types.AttributeValue {
		return map[string]types.AttributeValue{"pk": &types.AttributeValueMemberS{Value: v}}
	}

	_, err = client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: []types.TransactWriteItem{
			{ConditionCheck: &types.ConditionCheck{
				TableName:           aws.String(table),
				Key:                 pk("missing"),
				ConditionExpression: aws.String("attribute_exists(pk)"),
			}},
			{Put: &types.Put{TableName: aws.String(table), Item: pk("b")}},
		},
	})

	var tce *types.TransactionCanceledException
	require.ErrorAs(t, err, &tce)
	assert.True(t, strings.HasSuffix(tce.ErrorMessage(), "[ConditionalCheckFailed, None]"), tce.ErrorMessage())
}
