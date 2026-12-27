package lambda

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/blackbirdworks/gopherstack/pkgs/container"
	"github.com/blackbirdworks/gopherstack/pkgs/lockmetrics"
	"github.com/blackbirdworks/gopherstack/pkgs/logger"
)

const (
	// logTailBytes is the size of the LogResult tail (docs: "last 4 KB of the execution log").
	logTailBytes = 4096
	// logSettleIdle is how long the container output must stay quiet before an invocation's log is closed.
	logSettleIdle = 20 * time.Millisecond
	// logSettleMax bounds the wait for a chatty container.
	logSettleMax = 500 * time.Millisecond
	// logEOFWait bounds the wait for the output of an exited container to drain.
	logEOFWait = 3 * time.Second
	// maxPendingLogLines bounds the lines queued for a slow CloudWatch Logs backend.
	maxPendingLogLines = 10000
	// logPutBatch is the most lines sent to CloudWatch Logs in one call.
	logPutBatch = 1000
	// retainedTails is how many finished invocation logs are kept for LogResult.
	retainedTails = 16
	// defaultLogMemoryMB is the REPORT memory size when the function has none configured.
	defaultLogMemoryMB = 128
	// logStreamIDLen is the length of the execution environment id in a log stream name.
	logStreamIDLen = 32
)

// invocationLog is the log of one in-flight invocation.
type invocationLog struct {
	started time.Time
	reqID   string
	lines   []string
	size    int
}

// logRecorder writes a function's container output and invocation START/END/REPORT lines to one CloudWatch log
// stream and keeps each invocation's tail for LogResult.
type logRecorder struct {
	mu         *lockmetrics.RWMutex
	cwl        CWLogsBackend
	cur        *invocationLog
	wake       chan struct{}
	followDone chan struct{}
	tails      map[string]string
	cancel     context.CancelFunc
	group      string
	stream     string
	version    string
	loose      []string
	tailOrder  []string
	pending    []string
	memoryMB   int
	looseSize  int
	draining   bool
	streamOK   bool
}

func newLogRecorder() *logRecorder {
	return &logRecorder{
		mu:       lockmetrics.New("lambda.logRecorder"),
		wake:     make(chan struct{}),
		tails:    map[string]string{},
		version:  latestVersion,
		memoryMB: defaultLogMemoryMB,
	}
}

// configure points the recorder at the function's CloudWatch log group and a fresh log stream.
func (r *logRecorder) configure(cwl CWLogsBackend, fn *FunctionConfiguration) {
	group := logGroupFor(fn)
	version := functionVersionOrLatest(fn.Version)
	stream := fmt.Sprintf("%s/[%s]%s", time.Now().UTC().Format("2006/01/02"), version,
		strings.ReplaceAll(uuid.NewString(), "-", "")[:logStreamIDLen])

	r.mu.Lock("configure")
	defer r.mu.Unlock()

	r.cwl, r.group, r.stream, r.version = cwl, group, stream, version

	if fn.MemorySize > 0 {
		r.memoryMB = fn.MemorySize
	}
}

func (r *logRecorder) streamName() string {
	r.mu.RLock("streamName")
	defer r.mu.RUnlock()

	return r.stream
}

// follow streams the container's stdout and stderr into the recorder until ctx ends or the container goes away.
func (r *logRecorder) follow(ls container.LogStreamer, containerID string) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	r.mu.Lock("follow")
	r.cancel, r.followDone = cancel, done
	r.mu.Unlock()

	go func() {
		defer close(done)

		out, errw := &lineAssembler{emit: r.lines}, &lineAssembler{emit: r.lines}

		_ = ls.StreamLogs(ctx, containerID, out, errw)

		out.flush()
		errw.flush()
	}()
}

// stop ends the container output follow.
func (r *logRecorder) stop() {
	r.mu.RLock("stop")
	cancel := r.cancel
	r.mu.RUnlock()

	if cancel != nil {
		cancel()
	}
}

// lines records container output; each line belongs to the open invocation, or to the stretch between invocations.
func (r *logRecorder) lines(lines []string) {
	r.mu.Lock("lines")
	defer r.mu.Unlock()

	kept := lines[:0:0]

	for _, l := range lines {
		l = strings.TrimSuffix(l, "\r")
		if rest, ok := strings.CutPrefix(l, extensionLogMarker); ok {
			l = rest
		}

		if l != "" {
			kept = append(kept, l)
		}
	}

	if len(kept) == 0 {
		return
	}

	if r.cur != nil {
		r.cur.add(kept...)
	} else {
		r.addLoose(kept)
	}

	r.queueLocked(kept...)
	close(r.wake)
	r.wake = make(chan struct{})
}

func (r *logRecorder) addLoose(lines []string) {
	r.loose = append(r.loose, lines...)

	for _, l := range lines {
		r.looseSize += len(l) + 1
	}

	for len(r.loose) > 1 && r.looseSize-len(r.loose[0])-1 >= logTailBytes {
		r.looseSize -= len(r.loose[0]) + 1
		r.loose = r.loose[1:]
	}
}

func (l *invocationLog) add(lines ...string) {
	l.lines = append(l.lines, lines...)

	for _, s := range lines {
		l.size += len(s) + 1
	}

	for len(l.lines) > 1 && l.size-len(l.lines[0])-1 >= logTailBytes {
		l.size -= len(l.lines[0]) + 1
		l.lines = l.lines[1:]
	}
}

// begin opens the invocation's log with its START line.
func (r *logRecorder) begin(reqID string) {
	r.mu.Lock("begin")
	defer r.mu.Unlock()

	r.beginLocked(reqID, nil)
}

func (r *logRecorder) beginLocked(reqID string, prefix []string) {
	r.cur = &invocationLog{started: time.Now(), reqID: reqID}
	r.loose, r.looseSize = nil, 0

	start := fmt.Sprintf("START RequestId: %s Version: %s", reqID, r.version)
	r.cur.add(prefix...)
	r.cur.add(start)
	r.queueLocked(start)
}

// finish closes the invocation's log: it waits for the container output written so far to arrive, adds extra
// lines (such as a runtime exit error), then END and REPORT.
func (r *logRecorder) finish(ctx context.Context, reqID string, untilEOF bool, extra ...string) {
	r.settle(ctx, untilEOF)

	r.mu.Lock("finish")
	defer r.mu.Unlock()

	if r.cur == nil || r.cur.reqID != reqID {
		r.beginLocked(reqID, r.loose)
		r.cur.started = time.Now()
	}

	if len(extra) > 0 {
		r.cur.add(extra...)
		r.queueLocked(extra...)
	}

	elapsed := time.Since(r.cur.started)
	end := "END RequestId: " + reqID
	report := fmt.Sprintf(
		"REPORT RequestId: %s\tDuration: %.2f ms\tBilled Duration: %d ms\tMemory Size: %d MB\tMax Memory Used: %d MB",
		reqID, float64(elapsed)/float64(time.Millisecond), int64(math.Ceil(float64(elapsed)/float64(time.Millisecond))),
		r.memoryMB, r.memoryMB,
	)

	r.cur.add(end, report)
	r.queueLocked(end, report)
	r.keepTailLocked(reqID, r.cur)
	r.cur = nil
}

func (r *logRecorder) keepTailLocked(reqID string, l *invocationLog) {
	text := strings.Join(l.lines, "\n") + "\n"
	if len(text) > logTailBytes {
		text = text[len(text)-logTailBytes:]
	}

	r.tails[reqID] = text
	r.tailOrder = append(r.tailOrder, reqID)

	for len(r.tailOrder) > retainedTails {
		delete(r.tails, r.tailOrder[0])
		r.tailOrder = r.tailOrder[1:]
	}
}

// takeTail returns and forgets the last 4 KB of a finished invocation's log.
func (r *logRecorder) takeTail(reqID string) string {
	r.mu.Lock("takeTail")
	defer r.mu.Unlock()

	text := r.tails[reqID]
	delete(r.tails, reqID)

	return text
}

// settle waits until the container output has caught up: quiet for logSettleIdle, or, for an exited container,
// until the output stream ends. Without a follow there is nothing to wait for.
func (r *logRecorder) settle(ctx context.Context, untilEOF bool) {
	r.mu.RLock("settle")
	done, wake := r.followDone, r.wake
	r.mu.RUnlock()

	if done == nil {
		return
	}

	limit := logSettleMax
	if untilEOF {
		limit = logEOFWait
	}

	maxTimer := time.NewTimer(limit)
	defer maxTimer.Stop()

	idle := time.NewTimer(logSettleIdle)
	defer idle.Stop()

	for {
		select {
		case <-done:
			return
		case <-wake:
			r.mu.RLock("settle.wake")
			wake = r.wake
			r.mu.RUnlock()
			idle.Reset(logSettleIdle)
		case <-idle.C:
			if !untilEOF {
				return
			}
		case <-maxTimer.C:
			return
		case <-ctx.Done():
			return
		}
	}
}

func (r *logRecorder) queueLocked(lines ...string) {
	if r.cwl == nil || len(lines) == 0 {
		return
	}

	if room := maxPendingLogLines - len(r.pending); room < len(lines) {
		lines = lines[:max(room, 0)]
	}

	r.pending = append(r.pending, lines...)

	if !r.draining {
		r.draining = true

		go r.drain()
	}
}

// drain delivers queued lines in order, off the invocation path, until none are left.
func (r *logRecorder) drain() {
	ctx := context.Background()

	for {
		r.mu.Lock("drain")

		if len(r.pending) == 0 {
			r.draining = false
			r.mu.Unlock()

			return
		}

		batch := r.pending[:min(len(r.pending), logPutBatch)]
		r.pending = r.pending[len(batch):]
		cwl, group, stream, ready := r.cwl, r.group, r.stream, r.streamOK
		r.mu.Unlock()

		if !ready {
			if err := cwl.EnsureLogGroupAndStream(group, stream); err != nil {
				logger.Load(ctx).WarnContext(ctx, "lambda: failed to ensure log group/stream",
					"group", group, "error", err)

				continue
			}

			r.mu.Lock("drain.ready")
			r.streamOK = true
			r.mu.Unlock()
		}

		if err := cwl.PutLogLines(group, stream, batch); err != nil {
			logger.Load(ctx).WarnContext(ctx, "lambda: failed to put log lines", "group", group, "error", err)
		}
	}
}

// lineAssembler turns chunks of container output into lines.
type lineAssembler struct {
	emit func([]string)
	buf  []byte
}

func (l *lineAssembler) Write(p []byte) (int, error) {
	l.buf = append(l.buf, p...)

	var lines []string

	for {
		i := bytes.IndexByte(l.buf, '\n')
		if i < 0 {
			break
		}

		lines = append(lines, string(l.buf[:i]))
		l.buf = l.buf[i+1:]
	}

	if len(l.buf) > maxLogLineBytes {
		lines = append(lines, string(l.buf))
		l.buf = nil
	}

	if len(lines) > 0 {
		l.emit(lines)
	}

	return len(p), nil
}

func (l *lineAssembler) flush() {
	if len(l.buf) > 0 {
		l.emit([]string{string(l.buf)})
		l.buf = nil
	}
}
