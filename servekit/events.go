package servekit

import (
	"context"
	"encoding/json"
	"time"
)

// PublishEvent durably publishes a declared event through the ordinary host-call
// protocol. Keep id and occurred stable when retrying an acknowledged fact.
// The host establishes source and scope from the call context.
func (h *Host) PublishEvent(ctx context.Context, id, kind, subject string, occurred time.Time, data any) error {
	raw, err := json.Marshal(data)
	if err != nil {
		return err
	}
	var out struct{}
	return h.CallInto(ctx, "core.events.publish@1", map[string]any{"id": id, "type": kind, "subject": subject, "time": occurred, "data": json.RawMessage(raw)}, &out)
}
