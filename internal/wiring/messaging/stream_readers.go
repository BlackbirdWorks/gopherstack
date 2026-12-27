package messaging

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsddbstreams "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	ddbstreamstypes "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"

	ddbbackend "github.com/blackbirdworks/gopherstack/services/dynamodb"
	kinesisbackend "github.com/blackbirdworks/gopherstack/services/kinesis"
)

// KinesisShardParents maps each shard to its parents; a merged child lists both.
func KinesisShardParents(
	ctx context.Context, backend *kinesisbackend.InMemoryBackend, streamName string,
) (map[string][]string, error) {
	out, err := backend.DescribeStream(ctx, &kinesisbackend.DescribeStreamInput{StreamName: streamName})
	if err != nil {
		return nil, err
	}

	parents := make(map[string][]string)

	for _, s := range out.Shards {
		for _, id := range []string{s.ParentShardID, s.AdjacentParentShardID} {
			if id != "" {
				parents[s.ShardID] = append(parents[s.ShardID], id)
			}
		}
	}

	return parents, nil
}

// DDBStreamShardParents maps each DynamoDB Streams shard to its parent shard.
func DDBStreamShardParents(backend *ddbbackend.InMemoryDB, streamARN string) (map[string]string, error) {
	out, err := backend.DescribeStream(
		context.Background(),
		&awsddbstreams.DescribeStreamInput{StreamArn: aws.String(streamARN)},
	)
	if err != nil {
		return nil, err
	}

	parents := make(map[string]string)

	if out.StreamDescription != nil {
		for _, s := range out.StreamDescription.Shards {
			if s.ShardId != nil && s.ParentShardId != nil {
				parents[*s.ShardId] = *s.ParentShardId
			}
		}
	}

	return parents, nil
}

// SDKDDBStreamItemToWire converts a DynamoDB Streams SDK attribute map to DynamoDB JSON wire format.
func SDKDDBStreamItemToWire(item map[string]ddbstreamstypes.AttributeValue) map[string]any {
	out := make(map[string]any, len(item))

	for k, v := range item {
		if w := sdkDDBStreamAttrToWire(v); w != nil {
			out[k] = w
		}
	}

	return out
}

// sdkDDBStreamAttrToWire converts a single DynamoDB Streams SDK attribute value to DynamoDB JSON
// wire format (map[string]any). Unknown attribute types are returned as nil and are excluded by
// the caller.
func sdkDDBStreamAttrToWire(av ddbstreamstypes.AttributeValue) map[string]any {
	switch v := av.(type) {
	case *ddbstreamstypes.AttributeValueMemberS:
		return map[string]any{"S": v.Value}
	case *ddbstreamstypes.AttributeValueMemberN:
		return map[string]any{"N": v.Value}
	case *ddbstreamstypes.AttributeValueMemberBOOL:
		return map[string]any{"BOOL": v.Value}
	case *ddbstreamstypes.AttributeValueMemberNULL:
		return map[string]any{"NULL": v.Value}
	case *ddbstreamstypes.AttributeValueMemberB:
		return map[string]any{"B": v.Value}
	case *ddbstreamstypes.AttributeValueMemberSS:
		return map[string]any{"SS": v.Value}
	case *ddbstreamstypes.AttributeValueMemberNS:
		return map[string]any{"NS": v.Value}
	case *ddbstreamstypes.AttributeValueMemberBS:
		return map[string]any{"BS": v.Value}
	case *ddbstreamstypes.AttributeValueMemberM:
		return map[string]any{"M": SDKDDBStreamItemToWire(v.Value)}
	case *ddbstreamstypes.AttributeValueMemberL:
		items := make([]any, len(v.Value))
		for i, elem := range v.Value {
			items[i] = sdkDDBStreamAttrToWire(elem)
		}

		return map[string]any{"L": items}
	}

	return nil
}
