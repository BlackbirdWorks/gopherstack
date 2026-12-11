package dynamodb_test

import (
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/dynamodb"
	"github.com/blackbirdworks/gopherstack/services/dynamodb/models"
)

const keySizeTable = "K"

func keySizeValue(typ string, size int, multibyte bool) types.AttributeValue {
	if typ == "B" {
		return &types.AttributeValueMemberB{Value: []byte(strings.Repeat("b", size))}
	}

	if multibyte {
		return &types.AttributeValueMemberS{Value: strings.Repeat("é", size/2) + strings.Repeat("a", size%2)}
	}

	return &types.AttributeValueMemberS{Value: strings.Repeat("a", size)}
}

func newKeySizeDB(t *testing.T, typ string) *dynamodb.InMemoryDB {
	t.Helper()

	db := dynamodb.NewInMemoryDB()
	attrs := make([]models.AttributeDefinition, 0, 5)

	for _, n := range []string{"pk", "sk", "gh", "gr", "lr"} {
		attrs = append(attrs, models.AttributeDefinition{AttributeName: n, AttributeType: typ})
	}

	in := models.CreateTableInput{
		TableName:            keySizeTable,
		AttributeDefinitions: attrs,
		KeySchema: []models.KeySchemaElement{
			{AttributeName: "pk", KeyType: "HASH"},
			{AttributeName: "sk", KeyType: "RANGE"},
		},
		GlobalSecondaryIndexes: []models.GlobalSecondaryIndex{{
			IndexName: "g",
			KeySchema: []models.KeySchemaElement{
				{AttributeName: "gh", KeyType: "HASH"},
				{AttributeName: "gr", KeyType: "RANGE"},
			},
			Projection: models.Projection{ProjectionType: "KEYS_ONLY"},
		}},
		LocalSecondaryIndexes: []models.LocalSecondaryIndex{{
			IndexName: "l",
			KeySchema: []models.KeySchemaElement{
				{AttributeName: "pk", KeyType: "HASH"},
				{AttributeName: "lr", KeyType: "RANGE"},
			},
			Projection: models.Projection{ProjectionType: "KEYS_ONLY"},
		}},
	}
	_, err := db.CreateTable(t.Context(), models.ToSDKCreateTableInput(&in))
	require.NoError(t, err)

	return db
}

func keySizeItem(typ, target string, val types.AttributeValue) map[string]types.AttributeValue {
	item := map[string]types.AttributeValue{}
	for _, n := range []string{"pk", "sk", "gh", "gr", "lr"} {
		item[n] = keySizeValue(typ, 3, false)
	}

	item[target] = val

	return item
}

func keySizeCount(t *testing.T, db *dynamodb.InMemoryDB) int {
	t.Helper()

	out, err := db.Scan(t.Context(), &sdk.ScanInput{TableName: aws.String(keySizeTable)})
	require.NoError(t, err)

	return len(out.Items)
}

func keySizeWrite(
	t *testing.T,
	db *dynamodb.InMemoryDB,
	op, target string,
	item map[string]types.AttributeValue,
) error {
	t.Helper()

	ctx := t.Context()
	table := aws.String(keySizeTable)

	switch op {
	case "put":
		_, err := db.PutItem(ctx, &sdk.PutItemInput{TableName: table, Item: item})

		return err
	case "batch":
		_, err := db.BatchWriteItem(ctx, &sdk.BatchWriteItemInput{
			RequestItems: map[string][]types.WriteRequest{
				keySizeTable: {{PutRequest: &types.PutRequest{Item: item}}},
			},
		})

		return err
	case "transact":
		_, err := db.TransactWriteItems(ctx, &sdk.TransactWriteItemsInput{
			TransactItems: []types.TransactWriteItem{{Put: &types.Put{TableName: table, Item: item}}},
		})

		return err
	}

	key := map[string]types.AttributeValue{"pk": item["pk"], "sk": item["sk"]}
	in := &sdk.UpdateItemInput{TableName: table, Key: key}

	if target != "pk" && target != "sk" {
		in.UpdateExpression = aws.String("SET #t = :v")
		in.ExpressionAttributeNames = map[string]string{"#t": target}
		in.ExpressionAttributeValues = map[string]types.AttributeValue{":v": item[target]}
	}

	_, err := db.UpdateItem(ctx, in)

	return err
}

func TestKeySize_Limits(t *testing.T) {
	t.Parallel()

	targets := []struct {
		name   string
		attr   string
		errMsg string
		limit  int
	}{
		{"base hash", "pk", "Size of hashkey has exceeded the maximum size limit of2048 bytes", 2048},
		{"base range", "sk", "Aggregated size of all range keys has exceeded the size limit of 1024 bytes", 1024},
		{"gsi hash", "gh", "Size of hashkey has exceeded the maximum size limit of2048 bytes", 2048},
		{"gsi range", "gr", "Aggregated size of all range keys has exceeded the size limit of 1024 bytes", 1024},
		{"lsi range", "lr", "Aggregated size of all range keys has exceeded the size limit of 1024 bytes", 1024},
	}

	for _, tg := range targets {
		for _, typ := range []string{"S", "B"} {
			for _, multibyte := range []bool{false, true} {
				if typ == "B" && multibyte {
					continue
				}

				for _, op := range []string{"put", "update", "batch", "transact"} {
					for _, over := range []bool{false, true} {
						name := strings.Join([]string{tg.name, typ, op}, " ")
						if multibyte {
							name += " multibyte"
						}

						if over {
							name += " over"
						} else {
							name += " at limit"
						}

						t.Run(name, func(t *testing.T) {
							t.Parallel()

							size := tg.limit
							if over {
								size++
							}

							db := newKeySizeDB(t, typ)
							item := keySizeItem(typ, tg.attr, keySizeValue(typ, size, multibyte))

							err := keySizeWrite(t, db, op, tg.attr, item)

							if !over {
								require.NoError(t, err)
								assert.Equal(t, 1, keySizeCount(t, db))

								return
							}

							require.Error(t, err)
							assert.Contains(t, err.Error(), tg.errMsg)
							assert.Equal(t, 0, keySizeCount(t, db))
						})
					}
				}
			}
		}
	}
}

func TestKeySize_MultibyteUnderCharLimit(t *testing.T) {
	t.Parallel()

	db := newKeySizeDB(t, "S")
	val := &types.AttributeValueMemberS{Value: strings.Repeat("é", 600)}
	require.Less(t, len([]rune(val.Value)), 1024)

	err := keySizeWrite(t, db, "put", "gr", keySizeItem("S", "gr", val))
	require.Error(t, err)
	assert.Equal(t, 0, keySizeCount(t, db))
}

func TestKeySize_SparseIndex(t *testing.T) {
	t.Parallel()

	db := newKeySizeDB(t, "S")
	item := keySizeItem("S", "gr", keySizeValue("S", 3, false))
	delete(item, "gr")
	delete(item, "gh")

	require.NoError(t, keySizeWrite(t, db, "put", "gr", item))
	assert.Equal(t, 1, keySizeCount(t, db))
}
