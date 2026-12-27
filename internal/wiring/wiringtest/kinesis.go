package wiringtest

import (
	"context"
	"strings"
	"testing"

	kinesisbackend "github.com/blackbirdworks/gopherstack/services/kinesis"
)

const recordReadLimit = 100

// KinesisStreamContains reads every record currently on the stream's shards
// from TRIM_HORIZON and reports whether any record's data contains want.
func KinesisStreamContains(tb testing.TB, bk *kinesisbackend.InMemoryBackend, streamName, want string) bool {
	tb.Helper()

	ctx := context.Background()

	describeOut, err := bk.DescribeStream(ctx, &kinesisbackend.DescribeStreamInput{StreamName: streamName})
	if err != nil {
		return false
	}

	for _, shard := range describeOut.Shards {
		iterOut, iterErr := bk.GetShardIterator(ctx, &kinesisbackend.GetShardIteratorInput{
			StreamName:        streamName,
			ShardID:           shard.ShardID,
			ShardIteratorType: "TRIM_HORIZON",
		})
		if iterErr != nil {
			continue
		}

		recOut, recErr := bk.GetRecords(ctx, &kinesisbackend.GetRecordsInput{
			ShardIterator: iterOut.ShardIterator,
			Limit:         recordReadLimit,
		})
		if recErr != nil {
			continue
		}

		for _, r := range recOut.Records {
			if strings.Contains(string(r.Data), want) {
				return true
			}
		}
	}

	return false
}
