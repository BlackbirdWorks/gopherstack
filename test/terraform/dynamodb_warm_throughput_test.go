package terraform_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// dynamodbProviderV6Block pins provider v6, which waits for WarmThroughput.Status == ACTIVE after CreateTable.
func dynamodbProviderV6Block(addr string) string {
	return fmt.Sprintf(`terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
  required_version = ">= 1.0"
}

provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  skip_region_validation      = true

  endpoints {
    dynamodb = %[1]q
    sts      = %[1]q
  }
}
`, addr)
}

func TestTerraform_DDB_WarmThroughputDefault(t *testing.T) {
	t.Parallel()

	runTFTest(t, tfTestCase{
		name:       "provisioned table",
		fixture:    "dynamodb/warm_throughput",
		providerFn: dynamodbProviderV6Block,
		setup: func(t *testing.T, _ string) map[string]any {
			t.Helper()

			return map[string]any{"TableName": "tf-warm-" + uuid.NewString()[:8]}
		},
		verify: func(t *testing.T, ctx context.Context, vars map[string]any) {
			t.Helper()

			out, err := createDynamoDBClient(t).DescribeTable(ctx, &dynamodb.DescribeTableInput{
				TableName: aws.String(vars["TableName"].(string)),
			})
			require.NoError(t, err)
			require.NotNil(t, out.Table.WarmThroughput)
			assert.Equal(t, ddbtypes.TableStatusActive, out.Table.WarmThroughput.Status)
			require.Len(t, out.Table.GlobalSecondaryIndexes, 1)
			require.NotNil(t, out.Table.GlobalSecondaryIndexes[0].WarmThroughput)
			assert.Equal(t, ddbtypes.IndexStatusActive, out.Table.GlobalSecondaryIndexes[0].WarmThroughput.Status)
		},
	})
}
