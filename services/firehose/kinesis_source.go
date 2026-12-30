package firehose

import (
	"context"
	"fmt"
	"time"

	"github.com/blackbirdworks/gopherstack/pkgs/logger"
)

const (
	kinesisPollerInterval   = time.Second
	kinesisPollerBatchLimit = 100
	// kinesisSourceRetryInterval spaces re-checks while the source stream is denied or missing.
	kinesisSourceRetryInterval = 5 * time.Second
)

// launchKinesisPoller starts one goroutine per shard for the given Kinesis source stream.
// It stores the cancel func in b.pollerCancel[region][streamName] so DeleteDeliveryStream can stop it.
func (b *InMemoryBackend) launchKinesisPoller(region, firehoseStream, kinesisStreamARN, roleARN string) {
	ctx, cancel := context.WithCancel(b.svcCtx)

	func() {
		b.mu.Lock("launchKinesisPoller")
		defer b.mu.Unlock()

		b.pollerStore(region)[firehoseStream] = cancel
	}()

	go b.pollKinesisStream(ctx, region, firehoseStream, kinesisStreamARN, roleARN)
}

// pollKinesisStream waits until the source role may read the stream and the shards can be listed, then starts a
// per-shard polling loop. A denial or a missing stream is retried: AWS Firehose also begins reading once the role
// policy is fixed or the stream appears.
func (b *InMemoryBackend) pollKinesisStream(
	ctx context.Context,
	region, firehoseStream, kinesisStreamARN, roleARN string,
) {
	shards, ok := b.awaitKinesisShards(ctx, region, firehoseStream, kinesisStreamARN, roleARN)
	if !ok {
		return
	}

	for _, shardID := range shards {
		sid := shardID
		go b.pollKinesisShard(ctx, region, firehoseStream, kinesisStreamARN, roleARN, sid)
	}
}

// awaitKinesisShards returns the source stream's shards once readable; false means ctx ended first.
func (b *InMemoryBackend) awaitKinesisShards(
	ctx context.Context,
	region, firehoseStream, kinesisStreamARN, roleARN string,
) ([]string, bool) {
	warned := false

	for {
		var cause any

		if code := b.authorizeKinesisRead(roleARN, kinesisStreamARN); code != "" {
			cause = code
		} else if shards, err := b.kinesisBackend.ListShards(kinesisStreamARN); err != nil {
			cause = err
		} else {
			return shards, true
		}

		if !warned {
			warned = true

			logger.Load(ctx).WarnContext(ctx, "firehose kinesis poller: source not readable yet; retrying",
				"region", region, "stream", firehoseStream, "kinesis", kinesisStreamARN, "cause", cause)
		}

		if waitOrDone(ctx, kinesisSourceRetryInterval) {
			return nil, false
		}
	}
}

// pollKinesisShard reads one shard into the Firehose stream, rechecking the source role before every read.
func (b *InMemoryBackend) pollKinesisShard(
	ctx context.Context,
	region, firehoseStream, kinesisStream, roleARN, shardID string,
) {
	var lastSeq string

	iter, err := b.kinesisBackend.GetShardIterator(kinesisStream, shardID, lastSeq)
	if err != nil {
		logger.Load(ctx).WarnContext(ctx, "firehose kinesis poller: GetShardIterator failed",
			"region", region, "stream", firehoseStream, "shard", shardID, "error", err)

		return
	}

	for {
		if isDone(ctx) {
			return
		}

		if denied, stop := b.readDenied(ctx, roleARN, kinesisStream); denied {
			if stop {
				return
			}

			continue
		}

		records, nextIter, getErr := b.kinesisBackend.GetRecords(iter, kinesisPollerBatchLimit)
		if getErr != nil {
			logger.Load(ctx).WarnContext(ctx, "firehose kinesis poller: GetRecords failed",
				"region", region, "stream", firehoseStream, "shard", shardID, "error", getErr)

			if waitOrDone(ctx, kinesisPollerInterval) {
				return
			}

			iter = b.renewIterator(kinesisStream, shardID, lastSeq, iter)

			continue
		}

		b.injectBatch(ctx, region, firehoseStream, records)

		lastSeq = lastSequence(records, lastSeq)

		if nextIter == "" {
			return
		}

		iter = nextIter

		if len(records) == 0 && waitOrDone(ctx, kinesisPollerInterval) {
			return
		}
	}
}

// renewIterator reopens the shard just after the last delivered record, keeping cur when that fails.
func (b *InMemoryBackend) renewIterator(kinesisStream, shardID, lastSeq, cur string) string {
	if renewed, err := b.kinesisBackend.GetShardIterator(kinesisStream, shardID, lastSeq); err == nil {
		return renewed
	}

	return cur
}

func lastSequence(records []KinesisRecord, prev string) string {
	if n := len(records); n > 0 {
		return records[n-1].SequenceNumber
	}

	return prev
}

// readDenied reports whether the source role may not read now (denied) and, after waiting, whether ctx ended (stop).
func (b *InMemoryBackend) readDenied(ctx context.Context, roleARN, kinesisStream string) (bool, bool) {
	if b.authorizeKinesisRead(roleARN, kinesisStream) == "" {
		return false, false
	}

	return true, waitOrDone(ctx, kinesisSourceRetryInterval)
}

func (b *InMemoryBackend) injectBatch(ctx context.Context, region, firehoseStream string, records []KinesisRecord) {
	for _, rec := range records {
		if err := b.injectKinesisRecord(region, firehoseStream, rec.Data); err != nil {
			logger.Load(ctx).WarnContext(ctx, "firehose kinesis poller: inject failed",
				"region", region, "stream", firehoseStream, "error", err)
		}
	}
}

func isDone(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return true
	default:
		return false
	}
}

// waitOrDone sleeps for d or until ctx is done. Returns true if ctx was cancelled.
func waitOrDone(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()

	select {
	case <-ctx.Done():
		return true
	case <-t.C:
		return false
	}
}

// injectKinesisRecord appends a record to a KinesisStreamAsSource stream, bypassing the
// DirectPut type guard that PutRecord enforces.
func (b *InMemoryBackend) injectKinesisRecord(region, streamName string, data []byte) error {
	b.mu.Lock("injectKinesisRecord")
	defer b.mu.Unlock()

	s, ok := b.streams.Get(regionKey(region, streamName))
	if !ok {
		return fmt.Errorf("%w: stream %s not found in region %s", ErrNotFound, streamName, region)
	}

	s.noteBuffered(data)
	s.Records = append(s.Records, data)
	s.Metrics.TotalRecords++
	s.Metrics.TotalBytes += int64(len(data))

	return nil
}
