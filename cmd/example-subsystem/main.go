// Command example-subsystem is the reference Go implementation of the
// subsystem exchange protocol v1 (the SDK root package). It is
// a conformance fixture, not a product capability: it implements the
// required part of the fixture contract in sdk/spec/conformance, as the
// Python reference in src/internal/supervise/supervisetest/testdata/res/subsystems/example does, and both are run
// through the same conformance suite. Build it into a bundle's
// assets/bin/<platform>/ to run it as a subsystem.
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"time"
)

type envelope struct {
	Type         string          `json:"type"`
	ID           string          `json:"id,omitempty"`
	Protocol     int             `json:"protocol,omitempty"`
	Token        string          `json:"token,omitempty"`
	Name         string          `json:"name,omitempty"`
	Capabilities []descriptor    `json:"capabilities,omitempty"`
	Capability   string          `json:"capability,omitempty"`
	Input        json.RawMessage `json:"input,omitempty"`
	Output       json.RawMessage `json:"output,omitempty"`
	Error        *callError      `json:"error,omitempty"`
	Progress     *update         `json:"progress,omitempty"`
	Ready        bool            `json:"ready,omitempty"`
	Call         string          `json:"call,omitempty"`
}

type descriptor struct {
	Name     string          `json:"name"`
	Version  int             `json:"version"`
	Title    string          `json:"title,omitempty"`
	Input    json.RawMessage `json:"input,omitempty"`
	Output   json.RawMessage `json:"output,omitempty"`
	Effects  []string        `json:"effects,omitempty"`
	Requires []string        `json:"requires,omitempty"`
	Long     bool            `json:"long,omitempty"`
}

type callError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type update struct {
	Stage   string          `json:"stage,omitempty"`
	Message string          `json:"message,omitempty"`
	Done    int64           `json:"done,omitempty"`
	Total   int64           `json:"total,omitempty"`
	Unit    string          `json:"unit,omitempty"`
	Data    json.RawMessage `json:"data,omitempty"`
}

var (
	wmu     sync.Mutex
	enc     = json.NewEncoder(os.Stdout)
	cancels sync.Map       // call ID -> chan struct{}
	waiters sync.Map       // host-reply key (id + "/" + call) -> chan envelope
	running sync.WaitGroup // the calls in flight
)

func send(e envelope) {
	wmu.Lock()
	defer wmu.Unlock()
	_ = enc.Encode(e)
}

func schema(s string) json.RawMessage { return json.RawMessage(s) }

var caps = []descriptor{
	{Name: "examplego.echo", Version: 1, Title: "Echo text",
		Input:   schema(`{"type":"object","properties":{"text":{"type":"string"}},"required":["text"]}`),
		Output:  schema(`{"type":"object","properties":{"text":{"type":"string"},"from":{"type":"string"}}}`),
		Effects: []string{"read_only", "idempotent"}},
	{Name: "examplego.progress", Version: 1, Title: "Report staged progress", Long: true,
		Input:   schema(`{"type":"object","properties":{"steps":{"type":"integer"}}}`),
		Output:  schema(`{"type":"object","properties":{"done":{"type":"integer"}}}`),
		Effects: []string{"read_only", "idempotent"}},
	{Name: "examplego.slow", Version: 1, Title: "Sleep until done or cancelled", Long: true,
		Input:   schema(`{"type":"object","properties":{"ms":{"type":"integer"}}}`),
		Output:  schema(`{"type":"object","properties":{"slept":{"type":"integer"}}}`),
		Effects: []string{"read_only"}},
	{Name: "examplego.fail", Version: 1, Title: "Always fail with invalid",
		Input: schema(`{"type":"object"}`), Effects: []string{"read_only", "idempotent"}},
	{Name: "examplego.crash", Version: 1, Title: "Exit the process mid-call",
		Input: schema(`{"type":"object"}`), Effects: []string{"read_only"}},
}

func main() {
	// Drain, or the host closing stdin: answer the calls in flight, then
	// exit.
	defer running.Wait()
	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	for sc.Scan() {
		var e envelope
		if json.Unmarshal(sc.Bytes(), &e) != nil {
			continue
		}
		switch e.Type {
		case "hello":
			send(envelope{Type: "hello", Protocol: 1, Token: os.Getenv("CRAGGY_SUBSYSTEM_TOKEN"), Name: "example-go"})
		case "describe":
			send(envelope{Type: "describe-reply", ID: e.ID, Capabilities: caps})
		case "health":
			send(envelope{Type: "health-reply", ID: e.ID, Ready: true})
		case "cancel":
			if ch, ok := cancels.LoadAndDelete(e.ID); ok {
				close(ch.(chan struct{}))
			}
		case "host-reply":
			if ch, ok := waiters.Load(e.ID + "/" + e.Call); ok {
				ch.(chan envelope) <- e
			}
		case "drain":
			return
		case "invoke":
			// Registered here, not on the call's goroutine: a cancel
			// that is the very next message must find the call.
			cancel := make(chan struct{})
			cancels.Store(e.ID, cancel)
			running.Go(func() { invoke(e, cancel) })
		}
	}
}

func invoke(e envelope, cancel chan struct{}) {
	defer cancels.Delete(e.ID)
	fail := func(code, msg string) {
		send(envelope{Type: "error", ID: e.ID, Error: &callError{code, msg}})
	}
	done := func(v any) {
		b, _ := json.Marshal(v)
		send(envelope{Type: "result", ID: e.ID, Output: b})
	}
	var in map[string]json.RawMessage
	_ = json.Unmarshal(e.Input, &in)
	str := func(k string) string { var s string; _ = json.Unmarshal(in[k], &s); return s }
	num := func(k string) int64 { var n int64; _ = json.Unmarshal(in[k], &n); return n }

	switch e.Capability {
	case "examplego.echo@1", "examplego.echo":
		done(map[string]any{"text": str("text"), "from": "go"})
	case "examplego.progress@1", "examplego.progress":
		steps := num("steps")
		if steps < 1 {
			steps = 3
		}
		send(envelope{Type: "progress", ID: e.ID, Progress: &update{Stage: "prepare", Done: 1, Total: 1, Unit: "steps"}})
		for i := int64(1); i <= steps; i++ {
			select {
			case <-cancel:
				fail("cancelled", "cancelled by host")
				return
			default:
			}
			data, _ := json.Marshal(map[string]any{"step": i})
			send(envelope{Type: "progress", ID: e.ID, Progress: &update{Stage: "work", Message: fmt.Sprintf("step %d", i), Done: i, Total: steps, Unit: "steps", Data: data}})
			time.Sleep(5 * time.Millisecond)
		}
		done(map[string]any{"done": steps})
	case "examplego.slow@1", "examplego.slow":
		ms := num("ms")
		select {
		case <-time.After(time.Duration(ms) * time.Millisecond):
			done(map[string]any{"slept": ms})
		case <-cancel:
			fail("cancelled", "cancelled by host")
		}
	case "examplego.fail@1", "examplego.fail":
		fail("invalid", "example failure")
	case "examplego.crash@1", "examplego.crash":
		os.Exit(3)
	default:
		fail("not_found", "unknown capability "+e.Capability)
	}
}
