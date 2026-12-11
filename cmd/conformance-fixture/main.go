// Command conformance-fixture is the conformance fixture written with the
// Go provider kit (servekit). It implements the whole fixture contract in
// sdk/spec/conformance, so the suite can be run against the kit itself:
// the four required capabilities, and the optional log, host-call, hints,
// migrate, notify, changed, streams, contributions, types, context and oversize parts. It is a test
// fixture, not an example to copy.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/craggy-io/capability-services/registry"
	subsystem "github.com/craggy-io/subsystem-sdk-go"
	"github.com/craggy-io/subsystem-sdk-go/servekit"
)

const ns = "examplekit"

type text struct {
	Text string `json:"text"`
}

type echoOut struct {
	Text string `json:"text"`
	From string `json:"from"`
}

type remembered struct {
	Lab   string   `json:"lab"`
	Notes []string `json:"notes"`
}

func main() {
	host := servekit.NewHost()
	host.Migrate = func(ctx context.Context, from, to int) error {
		return appendNote(ctx, fmt.Sprintf("migrated from %d to %d", from, to))
	}

	// The set last accepted: each contribution as "kind/bundle/id", each
	// text content and each asset.
	type set struct {
		IDs    []string `json:"ids"`
		Texts  []string `json:"texts"`
		Assets []string `json:"assets"`
	}
	var (
		heldMu sync.Mutex
		held   = set{IDs: []string{}, Texts: []string{}, Assets: []string{}}
	)
	host.Contributions = func(ctx context.Context, kinds []subsystem.ContributedKind) ([]subsystem.RefusedContribution, error) {
		var refused []subsystem.RefusedContribution
		next := set{IDs: []string{}, Texts: []string{}, Assets: []string{}}
		for _, k := range kinds {
			for _, c := range k.Contributions {
				var content struct {
					Refuse bool `json:"refuse"`
				}
				if json.Unmarshal(c.Content, &content) == nil && content.Refuse {
					refused = append(refused, subsystem.RefusedContribution{Kind: k.Kind, Bundle: c.Bundle, ID: c.ID, Problem: "refused by its owner"})
				}
				id := k.Kind + "/" + c.Bundle + "/" + c.ID
				next.IDs = append(next.IDs, id)
				if text, err := c.Text(); err == nil {
					next.Texts = append(next.Texts, id+": "+text)
				}
				for _, a := range c.Assets {
					next.Assets = append(next.Assets, id+": "+a.Path+" at "+a.File)
				}
			}
		}
		if len(refused) > 0 {
			return refused, nil
		}
		heldMu.Lock()
		held = next
		heldMu.Unlock()
		return nil, nil
	}
	contributed := registry.Func(ns+".contributed", "List what was contributed to this subsystem's kinds",
		func(ctx context.Context, in map[string]any) (set, error) {
			heldMu.Lock()
			defer heldMu.Unlock()
			return held, nil
		}, registry.WithEffects(registry.ReadOnly|registry.Idempotent))

	echo := registry.Func(ns+".echo", "Echo text",
		func(ctx context.Context, in text) (echoOut, error) {
			host.Log(ctx, subsystem.LogRecord{Message: "echoed", Fields: map[string]any{"chars": len(in.Text)}})
			return echoOut{Text: in.Text, From: "go-kit"}, nil
		}, registry.WithEffects(registry.ReadOnly|registry.Idempotent))

	progress := registry.Func(ns+".progress", "Report staged progress",
		func(ctx context.Context, in struct {
			Steps int64 `json:"steps,omitempty"`
		}) (map[string]int64, error) {
			steps := in.Steps
			if steps < 1 {
				steps = 3
			}
			registry.Progress(ctx, registry.Update{Stage: "prepare", Done: 1, Total: 1, Unit: "steps"})
			for i := int64(1); i <= steps; i++ {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				registry.Progress(ctx, registry.Update{Stage: "work", Message: fmt.Sprintf("step %d", i),
					Done: i, Total: steps, Unit: "steps", Data: map[string]int64{"step": i}})
			}
			return map[string]int64{"done": steps}, nil
		}, registry.WithEffects(registry.ReadOnly|registry.Idempotent))
	progress.Long = true

	slow := registry.Func(ns+".slow", "Sleep until done or cancelled",
		func(ctx context.Context, in struct {
			MS int64 `json:"ms,omitempty"`
		}) (map[string]int64, error) {
			select {
			case <-time.After(time.Duration(in.MS) * time.Millisecond):
				return map[string]int64{"slept": in.MS}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}, registry.WithEffects(registry.ReadOnly))
	slow.Long = true

	fail := registry.Func(ns+".fail", "Always fail with invalid",
		func(ctx context.Context, in map[string]any) (any, error) {
			return nil, registry.Errorf(registry.Invalid, "example failure")
		}, registry.WithEffects(registry.ReadOnly|registry.Idempotent))

	wrap := registry.Func(ns+".wrap", "Echo through another subsystem via the host",
		func(ctx context.Context, in text) (map[string]string, error) {
			var out text
			if err := host.CallInto(ctx, "examplego.echo@1", in, &out); err != nil {
				return nil, err
			}
			return map[string]string{"wrapped": out.Text, "via": "examplego.echo"}, nil
		}, registry.WithEffects(registry.ReadOnly|registry.Idempotent))
	wrap.Requires = []string{"examplego.echo@1"}

	remember := registry.Func(ns+".remember", "Keep a note in this call's data folder and list the notes there",
		func(ctx context.Context, in struct {
			Note string `json:"note,omitempty"`
		}) (remembered, error) {
			if in.Note != "" {
				if err := appendNote(ctx, strings.ReplaceAll(in.Note, "\n", " ")); err != nil {
					return remembered{}, err
				}
			}
			out := remembered{Lab: servekit.Lab(ctx), Notes: []string{}}
			data, err := os.ReadFile(notesFile(ctx))
			if err == nil {
				out.Notes = strings.Split(strings.TrimRight(string(data), "\n"), "\n")
			}
			return out, nil
		}, registry.WithEffects(registry.Idempotent))

	touch := registry.Func(ns+".touch", "Announce that this subsystem's things changed",
		func(ctx context.Context, in map[string]any) (map[string]any, error) {
			host.NotifyFrom(ctx, ns+".things")
			return map[string]any{}, nil
		})

	var (
		heardMu sync.Mutex
		changes = []string{}
	)
	host.Changed = func(ctx context.Context, change subsystem.ChangedIn) error {
		heardMu.Lock()
		defer heardMu.Unlock()
		changes = append(changes, change.Topic+" from "+change.Source+" in "+servekit.Lab(ctx))
		return nil
	}
	heard := registry.Func(ns+".heard", "Report the changes this subsystem was told of",
		func(ctx context.Context, in map[string]any) (map[string][]string, error) {
			heardMu.Lock()
			defer heardMu.Unlock()
			return map[string][]string{"changes": append([]string{}, changes...)}, nil
		}, registry.WithEffects(registry.ReadOnly|registry.Idempotent))

	count := registry.Func(ns+".count", "Count to n on a stream channel",
		func(ctx context.Context, in struct {
			N int `json:"n,omitempty"`
		}) (map[string]int, error) {
			for i := 1; i <= in.N; i++ {
				if err := host.Chunk(ctx, "numbers", map[string]int{"n": i}); err != nil {
					return nil, err
				}
			}
			return map[string]int{"count": in.N}, nil
		}, registry.WithEffects(registry.ReadOnly))
	count.Long = true
	host.Channels(count.Ref(), subsystem.Channel{Name: "numbers", Description: "Each number as it is counted"})

	declare := registry.Func(ns+".declare", "Declare this subsystem's run-time types",
		func(ctx context.Context, in struct {
			Types []subsystem.TypeDecl `json:"types,omitempty"`
		}) (map[string]any, error) {
			host.DeclareTypes(in.Types)
			return map[string]any{}, nil
		})

	whoami := registry.Func(ns+".whoami", "Report what the host said about this call",
		func(ctx context.Context, in map[string]any) (map[string]any, error) {
			out := map[string]any{
				"caller":        nil,
				"sharedDataDir": servekit.SharedDataDir(ctx),
				"blobPoolDir":   servekit.BlobPoolDir(ctx),
			}
			if caller, ok := servekit.Caller(ctx); ok {
				out["caller"] = caller
			}
			return out, nil
		}, registry.WithEffects(registry.ReadOnly|registry.Idempotent))

	type sized struct {
		Bytes int `json:"bytes,omitempty"`
	}
	big := registry.Func(ns+".big", "Answer with text of a given size",
		func(ctx context.Context, in sized) (text, error) {
			return text{Text: strings.Repeat("x", in.Bytes)}, nil
		}, registry.WithEffects(registry.ReadOnly|registry.Idempotent))

	bigcall := registry.Func(ns+".bigcall", "Send text of a given size through the host",
		func(ctx context.Context, in sized) (map[string]int, error) {
			var out text
			if err := host.CallInto(ctx, "examplego.echo@1", text{Text: strings.Repeat("x", in.Bytes)}, &out); err != nil {
				return nil, err
			}
			return map[string]int{"sent": len(out.Text)}, nil
		}, registry.WithEffects(registry.ReadOnly|registry.Idempotent))
	bigcall.Requires = []string{"examplego.echo@1"}

	if err := servekit.Serve("conformance-fixture-go", []registry.Capability{echo, progress, slow, fail, wrap, remember, touch, heard, count, contributed, declare, whoami, big, bigcall}, host); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func notesFile(ctx context.Context) string { return filepath.Join(servekit.DataDir(ctx), "notes.txt") }

func appendNote(ctx context.Context, note string) error {
	f, err := os.OpenFile(notesFile(ctx), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.WriteString(note + "\n")
	return err
}
