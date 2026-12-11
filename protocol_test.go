package subsystem_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	subsystem "github.com/craggy-io/subsystem-sdk-go"
)

func TestParseRef(t *testing.T) {
	for ref, want := range map[string]struct {
		name    string
		version int
	}{
		"example.echo@1":      {"example.echo", 1},
		"example.echo@12":     {"example.echo", 12},
		"example.echo":        {"example.echo", 1}, // a bare name means version 1
		"suite.store.read@2":  {"suite.store.read", 2},
		"with-dash.and_under": {"with-dash.and_under", 1},
	} {
		name, version, err := subsystem.ParseRef(ref)
		if err != nil || name != want.name || version != want.version {
			t.Errorf("ParseRef(%q) = %q, %d, %v", ref, name, version, err)
		}
	}
	for _, bad := range []string{"", "nodot", "example.echo@0", "example.echo@x", "Example.Echo@1", "a..b@1", ".a@1"} {
		if _, _, err := subsystem.ParseRef(bad); !errors.Is(err, subsystem.ErrInvalid) {
			t.Errorf("ParseRef(%q) = %v, want ErrInvalid", bad, err)
		}
	}
}

func TestNamesAndRefs(t *testing.T) {
	if subsystem.NamespaceOf("suite.store.read") != "suite" || subsystem.NamespaceOf("single") != "single" {
		t.Error("NamespaceOf wrong")
	}
	if got := (subsystem.Descriptor{Name: "example.echo", Version: 3}).Ref(); got != "example.echo@3" {
		t.Errorf("Ref = %q", got)
	}
}

// Hints set by the host on a call's context are what a subsystem reads back.
func TestHints(t *testing.T) {
	ctx := subsystem.WithHints(context.Background(), map[string]json.RawMessage{subsystem.HintWorkspace: json.RawMessage(`"alpha"`)})
	if v, ok := subsystem.Hint(ctx, subsystem.HintWorkspace); !ok || string(v) != `"alpha"` {
		t.Errorf("Hint = %s, %v", v, ok)
	}
	if _, ok := subsystem.Hint(ctx, "missing"); ok {
		t.Error("a hint nobody set was found")
	}
	if len(subsystem.Hints(ctx)) != 1 || subsystem.Hints(context.Background()) != nil {
		t.Error("Hints wrong")
	}
}

// A log message carries the record and, optionally, the call it belongs to.
func TestLogEnvelope(t *testing.T) {
	data, err := json.Marshal(subsystem.Envelope{Type: subsystem.MsgLog, ID: "7", Log: &subsystem.LogRecord{
		Table: "scans", Message: "scanned", DurationUS: 1200, Fields: map[string]any{"files": 3},
	}})
	want := `{"type":"log","id":"7","log":{"table":"scans","message":"scanned","durationUs":1200,"fields":{"files":3}}}`
	if err != nil || string(data) != want {
		t.Errorf("envelope = %s, %v", data, err)
	}
	var back subsystem.Envelope
	if err := json.Unmarshal(data, &back); err != nil || back.Log == nil || back.Log.Table != "scans" {
		t.Errorf("decoded = %+v, %v", back, err)
	}
}

// One envelope is one JSON object with only the fields its type uses.
func TestEnvelopeEncoding(t *testing.T) {
	data, err := json.Marshal(subsystem.Envelope{Type: subsystem.MsgHealthReply, ID: "7", Ready: true})
	if err != nil || string(data) != `{"type":"health-reply","id":"7","ready":true}` {
		t.Errorf("envelope = %s, %v", data, err)
	}
}
