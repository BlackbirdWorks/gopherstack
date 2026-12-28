package lambda

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"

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
	// logPutBatchBytes and logEventOverhead mirror PutLogEvents' 1 MiB limit, which counts len(message)+26 per event.
	logPutBatchBytes = 1024 * 1024
	logEventOverhead = 26
	// retainedTails is how many finished invocation logs are kept for LogResult.
	retainedTails = 16
	// defaultLogMemoryMB is the REPORT memory size when the function has none configured.
	defaultLogMemoryMB = 128
	// logStreamIDLen is the length of the execution environment id in a log stream name.
	logStreamIDLen = 32
	// logSyncMarker prefixes the lines finish writes into the container's own output pipes to learn the
	// follow has read everything the function wrote before it responded.
	logSyncMarker = "\x1egopherstack-sync\x1e"
	logSyncScript = `printf '%s\n' "$1" >/proc/1/fd/1 && printf '%s\n' "$2" >/proc/1/fd/2`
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
	mu          *lockmetrics.RWMutex
	cwl         CWLogsBackend
	cur         *invocationLog
	wake        chan struct{}
	followDone  chan struct{}
	sealDone    chan struct{}
	asm         []*lineAssembler
	execer      container.Execer
	syncSeen    map[string]bool
	containerID string
	tails       map[string]string
	cancel      context.CancelFunc
	group       string
	stream      string
	version     string
	loose       []string
	tailOrder   []string
	pending     []string
	memoryMB    int
	looseSize   int
	draining    bool
	sealing     bool
	streamOK    bool
	stopped     bool
	followEnd   bool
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

	out, errw := &lineAssembler{r: r}, &lineAssembler{r: r}

	r.mu.Lock("follow")
	r.cancel, r.followDone, r.followEnd = cancel, done, false
	r.containerID, r.syncSeen = containerID, map[string]bool{}
	r.execer, _ = ls.(container.Execer)
	r.asm = []*lineAssembler{out, errw}
	r.mu.Unlock()

	go func() {
		defer close(done)

		_ = ls.StreamLogs(ctx, containerID, out, errw)

		r.mu.Lock("follow.end")
		r.flushPartialsLocked()
		r.followEnd = true
		closeMu := r.releasableLocked()
		r.mu.Unlock()

		if closeMu {
			r.mu.Close()
		}
	}()
}

// stop ends the container output follow and releases the recorder's lock metrics once its workers are idle.
func (r *logRecorder) stop() {
	r.mu.Lock("stop")
	cancel := r.cancel
	r.stopped = true
	closeMu := r.releasableLocked()
	r.mu.Unlock()

	if cancel != nil {
		cancel()
	}

	if closeMu {
		r.mu.Close()
	}
}

// releasableLocked reports whether the recorder is stopped with no follow or drain worker left to use its lock.
func (r *logRecorder) releasableLocked() bool {
	return r.stopped && (r.followDone == nil || r.followEnd) && !r.draining && !r.sealing
}

func (r *logRecorder) flushPartialsLocked() {
	for _, a := range r.asm {
		a.flushLocked()
	}
}

// lines records container output; each line belongs to the open invocation, or to the stretch between invocations.
func (r *logRecorder) lines(lines []string) {
	r.mu.Lock("lines")
	defer r.mu.Unlock()

	r.linesLocked(lines)
}

func (r *logRecorder) linesLocked(lines []string) {
	kept := lines[:0:0]

	for _, l := range lines {
		l = strings.TrimSuffix(l, "\r")
		if rest, ok := strings.CutPrefix(l, extensionLogMarker); ok {
			l = rest
		}

		if i := strings.Index(l, logSyncMarker); i >= 0 {
			if _, waiting := r.syncSeen[l[i:]]; waiting {
				r.syncSeen[l[i:]] = true
			}

			l = l[:i]
		}

		if l != "" {
			kept = append(kept, l)
		}
	}

	if len(kept) == 0 {
		r.wakeLocked()

		return
	}

	if r.cur != nil {
		r.cur.add(kept...)
	} else {
		r.addLoose(kept)
	}

	r.queueLocked(kept...)
	r.wakeLocked()
}

func (r *logRecorder) wakeLocked() {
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
	r.mu.RLock("begin.seal")
	sealed := r.sealDone
	r.mu.RUnlock()

	if sealed != nil {
		<-sealed
	}

	r.mu.Lock("begin")
	defer r.mu.Unlock()

	r.beginLocked(reqID, r.loose)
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

	r.flushPartialsLocked()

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

// finishAsync seals the invocation's log in the background; the next begin waits for it, keeping log order.
func (r *logRecorder) finishAsync(ctx context.Context, reqID string) {
	sealed := make(chan struct{})

	r.mu.Lock("finishAsync")
	r.sealing, r.sealDone = true, sealed
	r.mu.Unlock()

	go func() {
		sealCtx, cancel := context.WithTimeout(ctx, logEOFWait)
		defer cancel()

		r.finish(sealCtx, reqID, false)

		r.mu.Lock("finishAsync.end")
		r.sealing = false
		closeMu := r.releasableLocked()
		r.mu.Unlock()

		close(sealed)

		if closeMu {
			r.mu.Close()
		}
	}()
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

	if !untilEOF && r.awaitSyncMarkers(ctx, done) {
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
			closeMu := r.releasableLocked()
			r.mu.Unlock()

			if closeMu {
				r.mu.Close()
			}

			return
		}

		batch := r.pending[:batchLen(r.pending)]
		r.pending = r.pending[len(batch):]
		cwl, group, stream := r.cwl, r.group, r.stream
		r.mu.Unlock()

		r.deliver(ctx, cwl, group, stream, batch)
	}
}

// batchLen is how many leading lines fit one PutLogEvents call; always at least one.
func batchLen(pending []string) int {
	n, size := 0, 0

	for n < len(pending) && n < logPutBatch {
		size += len(pending[n]) + logEventOverhead
		if size > logPutBatchBytes && n > 0 {
			break
		}

		n++
	}

	return n
}

// deliver puts a batch, re-ensuring the log group and stream first when it has not been done or a put failed.
func (r *logRecorder) deliver(ctx context.Context, cwl CWLogsBackend, group, stream string, batch []string) {
	const attempts = 2

	for attempt := range attempts {
		r.mu.RLock("deliver")
		ready := r.streamOK
		r.mu.RUnlock()

		if !ready {
			if err := cwl.EnsureLogGroupAndStream(group, stream); err != nil {
				logger.Load(ctx).WarnContext(ctx, "lambda: failed to ensure log group/stream",
					"group", group, "error", err)

				return
			}

			r.setStreamOK(true)
		}

		err := cwl.PutLogLines(group, stream, batch)
		if err == nil {
			return
		}

		r.setStreamOK(false)

		if attempt == attempts-1 {
			logger.Load(ctx).WarnContext(ctx, "lambda: failed to put log lines", "group", group, "error", err)
		}
	}
}

func (r *logRecorder) setStreamOK(ok bool) {
	r.mu.Lock("streamOK")
	r.streamOK = ok
	r.mu.Unlock()
}

// lineAssembler turns chunks of one container output stream into lines for the recorder.
type lineAssembler struct {
	r   *logRecorder
	buf []byte
}

func (l *lineAssembler) Write(p []byte) (int, error) {
	l.r.mu.Lock("assemble")
	defer l.r.mu.Unlock()

	l.buf = append(l.buf, p...)

	var lines []string

	for {
		i := bytes.IndexByte(l.buf, '\n')
		if i < 0 {
			break
		}

		lines = append(lines, chunkLine(l.buf[:i])...)
		l.buf = l.buf[i+1:]
	}

	if len(l.buf) > maxLogLineBytes {
		lines = append(lines, chunkLine(l.buf)...)
		l.buf = nil
	}

	if len(lines) > 0 {
		l.r.linesLocked(lines)
	}

	return len(p), nil
}

func (l *lineAssembler) flushLocked() {
	if len(l.buf) > 0 {
		l.r.linesLocked(chunkLine(l.buf))
		l.buf = nil
	}
}

// chunkLine splits a line into messages CloudWatch Logs accepts, never cutting a UTF-8 sequence.
func chunkLine(line []byte) []string {
	var out []string

	for len(line) > maxLogLineBytes {
		n := maxLogLineBytes
		for n > 0 && !utf8.RuneStart(line[n]) {
			n--
		}

		if n == 0 {
			n = maxLogLineBytes
		}

		out = append(out, string(line[:n]))
		line = line[n:]
	}

	return append(out, string(line))
}

// awaitSyncMarkers writes a marker into each of the container's output pipes and waits for the follow to read
// both back; pipes are ordered, so everything written before them has then arrived. False means no marker was sent.
func (r *logRecorder) awaitSyncMarkers(ctx context.Context, done <-chan struct{}) bool {
	r.mu.RLock("awaitSyncMarkers")
	x, id := r.execer, r.containerID
	r.mu.RUnlock()

	if x == nil {
		return false
	}

	tok := logSyncMarker + uuid.NewString()
	outMark, errMark := tok+"1", tok+"2"

	r.mu.Lock("awaitSyncMarkers.register")
	r.syncSeen[outMark], r.syncSeen[errMark] = false, false
	r.mu.Unlock()

	defer func() {
		r.mu.Lock("awaitSyncMarkers.release")
		delete(r.syncSeen, outMark)
		delete(r.syncSeen, errMark)
		r.mu.Unlock()
	}()

	res, err := x.Exec(ctx, id, []string{shellPath, "-c", logSyncScript, shellPath, outMark, errMark})
	if err != nil || res.ExitCode != 0 {
		return false
	}

	limit := time.NewTimer(logSettleMax)
	defer limit.Stop()

	for {
		r.mu.RLock("awaitSyncMarkers.check")
		seen, wake2 := r.syncSeen[outMark] && r.syncSeen[errMark], r.wake
		r.mu.RUnlock()

		if seen {
			return true
		}

		select {
		case <-wake2:
		case <-done:
			return true
		case <-limit.C:
			return true
		case <-ctx.Done():
			return true
		}
	}
}
