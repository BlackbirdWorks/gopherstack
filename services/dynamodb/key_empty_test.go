package dynamodb_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/dynamodb"
)

func TestKeyEmpty_Rejected(t *testing.T) {
	t.Parallel()

	empty := map[string]types.AttributeValue{
		"S": &types.AttributeValueMemberS{Value: ""},
		"B": &types.AttributeValueMemberB{Value: []byte{}},
	}

	tests := []struct {
		name    string
		typ     string
		attr    string
		wantMsg string
	}{
		{"base hash s", "S", "pk", "cannot contain an empty string value. Key: pk"},
		{"base hash b", "B", "pk", "cannot contain an empty binary value. Key: pk"},
		{"base range s", "S", "sk", "cannot contain an empty string value. Key: sk"},
		{"base range b", "B", "sk", "cannot contain an empty binary value. Key: sk"},
		{
			"gsi hash s", "S", "gh",
			"A value specified for a secondary index key is not supported. " +
				"The AttributeValue for a key attribute cannot contain an empty string value. IndexName: g, IndexKey: gh",
		},
		{
			"gsi range b", "B", "gr",
			"A value specified for a secondary index key is not supported. " +
				"The AttributeValue for a key attribute cannot contain an empty binary value. IndexName: g, IndexKey: gr",
		},
		{
			"lsi range s", "S", "lr",
			"A value specified for a secondary index key is not supported. " +
				"The AttributeValue for a key attribute cannot contain an empty string value. IndexName: l, IndexKey: lr",
		},
	}

	for _, tt := range tests {
		for _, op := range []string{"put", "batch", "transact"} {
			t.Run(tt.name+" "+op, func(t *testing.T) {
				t.Parallel()

				db := newKeySizeDB(t, tt.typ)
				require.NoError(t, db.EnableStream(t.Context(), keySizeTable, "NEW_AND_OLD_IMAGES"))

				item := keySizeItem(tt.typ, tt.attr, empty[tt.typ])
				err := keySizeWrite(t, db, op, tt.attr, item)

				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantMsg)
				assert.Equal(t, 0, keySizeCount(t, db))
				assert.Empty(t, db.GetRecentEvents(keySizeTable))
			})
		}
	}
}

func TestKeyEmpty_NonKeyAllowed(t *testing.T) {
	t.Parallel()

	db := newKeySizeDB(t, "S")
	item := keySizeItem("S", "pk", keySizeValue("S", 3, false))
	item["other"] = &types.AttributeValueMemberS{Value: ""}

	require.NoError(t, keySizeWrite(t, db, "put", "pk", item))
	assert.Equal(t, 1, keySizeCount(t, db))
}

func TestTransactWriteItems_CancellationMessageCodes(t *testing.T) {
	t.Parallel()

	const prefix = "Transaction cancelled, please refer cancellation reasons for specific reasons"

	tests := []struct {
		name  string
		items func(table *string) []types.TransactWriteItem
		want  string
	}{
		{
			name: "condition failed second",
			items: func(table *string) []types.TransactWriteItem {
				return []types.TransactWriteItem{
					{Put: &types.Put{TableName: table, Item: auditPk("a")}},
					{Put: &types.Put{
						TableName: table, Item: auditPk("b"),
						ConditionExpression: aws.String("attribute_exists(pk)"),
					}},
				}
			},
			want: prefix + " [None, ConditionalCheckFailed]",
		},
		{
			name: "condition check first",
			items: func(table *string) []types.TransactWriteItem {
				return []types.TransactWriteItem{
					{ConditionCheck: &types.ConditionCheck{
						TableName: table, Key: auditPk("a"),
						ConditionExpression: aws.String("attribute_exists(pk)"),
					}},
					{Put: &types.Put{TableName: table, Item: auditPk("b")}},
				}
			},
			want: prefix + " [ConditionalCheckFailed, None]",
		},
		{
			name: "duplicate item",
			items: func(table *string) []types.TransactWriteItem {
				return []types.TransactWriteItem{
					{Put: &types.Put{TableName: table, Item: auditPk("a")}},
					{Put: &types.Put{TableName: table, Item: auditPk("a")}},
				}
			},
			want: prefix + " [None, DuplicateItem]",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			db := dynamodb.NewInMemoryDB()
			setupAuditTable(t, db)

			_, err := db.TransactWriteItems(t.Context(), &sdk.TransactWriteItemsInput{
				TransactItems: tt.items(aws.String(auditTableName)),
			})

			wireErr := asTransactionCanceled(t, err)
			assert.Equal(t, tt.want, wireErr.Message)
		})
	}
}

func auditPk(v string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{"pk": &types.AttributeValueMemberS{Value: v}}
}
