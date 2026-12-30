package gcpeventarc_test

import (
	"sync"
	"testing"

	"cloud.google.com/go/logging/apiv2/loggingpb"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/cloud/audit"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/blackbirdworks/gopherstack/services/gcpeventarc"
)

func TestReadPathsDoNotWriteTables(t *testing.T) {
	t.Parallel()

	tests := []struct {
		run  func(b *gcpeventarc.InMemoryBackend, entry *loggingpb.LogEntry)
		name string
	}{
		{name: "log entries", run: func(b *gcpeventarc.InMemoryBackend, e *loggingpb.LogEntry) { b.HandleLogEntry(e) }},
		{name: "bus publish", run: func(b *gcpeventarc.InMemoryBackend, _ *loggingpb.LogEntry) {
			_ = b.PublishToBus("projects/p/locations/l/messageBuses/b", map[string]any{})
		}},
	}

	pp, err := anypb.New(&audit.AuditLog{
		ServiceName:  "storage.googleapis.com",
		MethodName:   "storage.buckets.create",
		ResourceName: "projects/_/buckets/b",
	})
	require.NoError(t, err)

	entry := &loggingpb.LogEntry{
		LogName: "projects/p/logs/cloudaudit.googleapis.com%2Factivity",
		Payload: &loggingpb.LogEntry_ProtoPayload{ProtoPayload: pp},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			for range 200 {
				b := gcpeventarc.NewInMemoryBackend()

				var wg sync.WaitGroup

				for range 4 {
					wg.Go(func() {
						tt.run(b, entry)
						b.HandleLogEntry(entry)
					})
				}

				wg.Wait()
			}
		})
	}
}
