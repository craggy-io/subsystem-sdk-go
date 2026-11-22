package servekit

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/craggy-io/capability-services/registry"
)

// Calls is one call through the host: what *Host is to a helper here, and
// what the Caller of a generated client (internal/hostclient) is. A test
// gives a helper a fake.
type Calls interface {
	Call(ctx context.Context, ref string, in any) (json.RawMessage, error)
}

// SettingsValues is the core capability that hands a subsystem the values
// of the settings it declared in its subsystem.yaml. A subsystem that reads
// settings lists it under requires.
const SettingsValues = "core.settings.values@1"

// Settings reads a subsystem's own settings through the host. Name every
// key the subsystem reads when making it: one host call fetches them all.
//
// The host decides each value (what a person set, else the setting's
// environment variable, else its declared default), so nothing here reads
// the environment or holds a default of its own beyond the one a getter is
// given for a value the host did not send.
type Settings struct {
	host Calls
	keys []string
	keep time.Duration

	mu     sync.Mutex
	at     time.Time
	values Values
}

// NewSettings makes a reader of the given keys, each declared under
// settings in the subsystem's subsystem.yaml. The host refuses the whole
// read when one is not.
func NewSettings(host Calls, keys ...string) *Settings {
	return &Settings{host: host, keys: keys}
}

// Keep makes s reuse what it read for d instead of asking the host on
// every Read, for a capability that is called many times a second. A
// changed setting then applies up to d late, so keep d to a second or two.
// A secret is held in memory for as long.
func (s *Settings) Keep(d time.Duration) *Settings {
	s.keep = d
	return s
}

// Read fetches the values. It is a host call: make it inside a capability
// call, with that call's context, never when the process starts.
func (s *Settings) Read(ctx context.Context) (Values, error) {
	s.mu.Lock()
	if s.values != nil && s.keep > 0 && time.Since(s.at) < s.keep {
		defer s.mu.Unlock()
		return s.values, nil
	}
	s.mu.Unlock()
	raw, err := s.host.Call(ctx, SettingsValues, map[string][]string{"keys": s.keys})
	if err != nil {
		return nil, fmt.Errorf("reading settings: %w", err)
	}
	var out struct {
		Values Values `json:"values"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("reading settings: %w", err)
	}
	if out.Values == nil {
		out.Values = Values{}
	}
	s.mu.Lock()
	s.at, s.values = time.Now(), out.Values
	s.mu.Unlock()
	return out.Values, nil
}

// Values are setting values by key, as the host sent them: a string, a
// number (an integer setting) or a bool. A value may be a secret: never
// log one or return one from a capability.
type Values map[string]any

// String is the string setting key, or def when the host sent none or an
// empty one.
func (v Values) String(key, def string) string {
	if s, ok := v[key].(string); ok && s != "" {
		return s
	}
	return def
}

// whole is the integer setting key, when the host sent a whole number.
func (v Values) whole(key string) (int64, bool) {
	f, ok := v[key].(float64)
	if !ok || f != math.Trunc(f) {
		return 0, false
	}
	return int64(f), true
}

// Int is the integer setting key, or def when the host sent none.
func (v Values) Int(key string, def int64) int64 {
	if n, ok := v.whole(key); ok {
		return n
	}
	return def
}

// IntIn is the integer setting key, which must be from min to max: the
// host checks a value's type, not its range. The error is unavailable and
// names the setting and its range, for the person who set it.
func (v Values) IntIn(key string, min, max int64) (int64, error) {
	n, ok := v.whole(key)
	if !ok || n < min || n > max {
		return 0, registry.Errorf(registry.Unavailable, "setting %s takes a whole number from %d to %d; it is %v", key, min, max, v[key])
	}
	return n, nil
}

// Bool is the boolean setting key, or def when the host sent none.
func (v Values) Bool(key string, def bool) bool {
	if b, ok := v[key].(bool); ok {
		return b
	}
	return def
}
