// Package wiringtest holds fakes shared by wiring package tests.
package wiringtest

import (
	"sync/atomic"
	"time"
)

// StreamSettleWait safely exceeds Kinesis's internal transient-state
// transition delay (streamTransitionDelay, 250ms in services/kinesis/models.go) so a
// single FakeClock.Advance call is guaranteed to move a CREATING/UPDATING
// stream past its ReadyAt deadline.
const StreamSettleWait = time.Second

// FakeClock is a goroutine-safe, manually-advanced clock for driving
// Kinesis's lazy stream-transition deadlines deterministically in tests that
// exercise it in-process (via InMemoryBackend.WithClock), including through
// another service's fire-and-forget delivery goroutine (e.g. DynamoDB's
// KinesisEmitter, EventBridge's target retry loop). Mirrors
// services/kinesis/faketime_test.go's fakeClock.
type FakeClock struct {
	now atomic.Pointer[time.Time]
}

// NewFakeClock creates a FakeClock starting at start.
func NewFakeClock(start time.Time) *FakeClock {
	c := &FakeClock{}
	c.now.Store(&start)

	return c
}

// Now returns the clock's current time. Suitable as InMemoryBackend.WithClock's argument.
func (c *FakeClock) Now() time.Time {
	return *c.now.Load()
}

// Advance moves the clock forward by d.
func (c *FakeClock) Advance(d time.Duration) {
	next := c.Now().Add(d)
	c.now.Store(&next)
}
