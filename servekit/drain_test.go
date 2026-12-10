package servekit

import (
	"context"
	"errors"
	"testing"
	"time"

	subsystem "github.com/craggy-io/subsystem-sdk-go"
)

// A host-call made once Serve has stopped reading fails, as does one
// waiting then, instead of waiting for a reply nothing will read.
func TestAHostCallFailsOnceServeStopsReading(t *testing.T) {
	h := NewHost()
	h.send = func(subsystem.Envelope) error { return nil }
	ctx := withCallID(context.Background(), "c1")
	waiting := make(chan error, 1)
	go func() { _, err := h.Call(ctx, "x.y@1", nil); waiting <- err }()
	time.Sleep(20 * time.Millisecond)
	h.stopReading()
	for _, err := range []error{<-waiting, func() error { _, err := h.Call(ctx, "x.y@1", nil); return err }()} {
		if !errors.Is(err, subsystem.ErrUnavailable) {
			t.Fatalf("host-call after Serve stopped = %v", err)
		}
	}
}
