package integration_test

import (
	"context"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIntegration_DDB_WarmThroughputDefault(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	client := createDynamoDBClient(t)

	tests := []struct {
		name string
		mode types.BillingMode
	}{
		{name: "provisioned", mode: types.BillingModeProvisioned},
		{name: "on demand", mode: types.BillingModePayPerRequest},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			tableName := "WarmDefault-" + uuid.NewString()

			in := &dynamodb.CreateTableInput{
				TableName:   aws.String(tableName),
				BillingMode: tt.mode,
				AttributeDefinitions: []types.AttributeDefinition{
					{AttributeName: aws.String("pk"), AttributeType: types.ScalarAttributeTypeS},
					{AttributeName: aws.String("gk"), AttributeType: types.ScalarAttributeTypeS},
				},
				KeySchema: []types.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: types.KeyTypeHash}},
				GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{{
					IndexName:  aws.String("gsi"),
					KeySchema:  []types.KeySchemaElement{{AttributeName: aws.String("gk"), KeyType: types.KeyTypeHash}},
					Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
				}},
			}

			if tt.mode == types.BillingModeProvisioned {
				pt := &types.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(5), WriteCapacityUnits: aws.Int64(5)}
				in.ProvisionedThroughput = pt
				in.GlobalSecondaryIndexes[0].ProvisionedThroughput = pt
			}

			_, err := client.CreateTable(ctx, in)
			require.NoError(t, err)

			t.Cleanup(func() {
				cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()

				_, _ = client.DeleteTable(cleanupCtx, &dynamodb.DeleteTableInput{TableName: aws.String(tableName)})
			})

			out, err := client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(tableName)})
			require.NoError(t, err)
			require.NotNil(t, out.Table.WarmThroughput)
			assert.Equal(t, types.TableStatusActive, out.Table.WarmThroughput.Status)
			assert.Positive(t, aws.ToInt64(out.Table.WarmThroughput.ReadUnitsPerSecond))
			assert.Positive(t, aws.ToInt64(out.Table.WarmThroughput.WriteUnitsPerSecond))

			require.Len(t, out.Table.GlobalSecondaryIndexes, 1)
			gw := out.Table.GlobalSecondaryIndexes[0].WarmThroughput
			require.NotNil(t, gw)
			assert.Equal(t, types.IndexStatusActive, gw.Status)
		})
	}
}
