// Package servekit is the Go SDK for a subsystem process: it serves a set
// of registry.Capability values over exchange protocol v1 on stdio, and
// gives those capabilities' domain ports a Host to make host-mediated
// nested calls with. A subsystem binary is a small main that constructs its
// units against servekit ports and calls Serve.
package servekit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/craggy-io/capability-services/registry"
	subsystem "github.com/craggy-io/subsystem-sdk-go"
)

// Host is the nested-call client domain ports use inside a subsystem. It
// is constructed before the units that take it as a port; Serve binds its
// transport. Calls are attributed to the invoke whose context they carry.
type Host struct {
	mu      sync.Mutex
	send    func(subsystem.Envelope) error
	waiters map[string]chan subsystem.Envelope
	seq     int
	// gone is closed once Serve stops reading: no host reply arrives
	// after that, so a host-call fails rather than waits.
	gone     chan struct{}
	goneOnce sync.Once
	logs     bool // the host accepts log messages
	notify   bool // the host accepts notify messages
	streams  bool // the host accepts chunk messages
	typed    bool // the host accepts types messages
	// types is the set DeclareTypes last gave, and declared whether it
	// was ever called.
	types    []subsystem.TypeDecl
	declared bool
	// channels are the stream channels of each capability, by name@version.
	channels map[string][]subsystem.Channel
	// OnInvoke, when set, runs at the start of every invoke with that
	// invoke's context (so it may itself host-call, e.g. to refresh
	// settings values from the host).
	OnInvoke func(ctx context.Context)
	// Migrate, when set, brings one private data folder from one data
	// version to the next: the host invokes it, before this version of
	// the subsystem serves anything, for each folder that is behind the
	// data version declared in subsystem.yaml. DataDir(ctx) is the folder
	// and Lab(ctx) its lab. An error makes the host put the folder back
	// and keep the previous version running.
	Migrate func(ctx context.Context, from, to int) error
	// Contributions, when set, takes the content other bundles contribute
	// to the kinds this subsystem declares in subsystem.yaml. The host
	// calls it with the whole set before this instance registers anything,
	// and again whenever the set changes. Return the contributions it
	// won't take, each with the reason; with none, use exactly the set it
	// was given from then on. Refuse anything and keep the previous set:
	// the host then fails the change that altered it.
	Contributions func(ctx context.Context, kinds []subsystem.ContributedKind) ([]subsystem.RefusedContribution, error)
	// Changed, when set, is told that a topic the subsystem.yaml lists
	// under subscribes was announced by another subsystem. ctx is a
	// call's: Lab(ctx) is the lab the change happened in, "" for none,
	// and the host can be called through it. A change says that something
	// changed, never what, and several may arrive as one. An error is
	// recorded by the host and changes nothing else.
	Changed func(ctx context.Context, change subsystem.ChangedIn) error
}

// NewHost builds an unbound Host for wiring domain ports.
func NewHost() *Host {
	return &Host{waiters: map[string]chan subsystem.Envelope{}, channels: map[string][]subsystem.Channel{}, gone: make(chan struct{})}
}

// Channels declares the stream channels a capability sends chunks on, by
// its name@version. Call it before Serve.
func (h *Host) Channels(ref string, channels ...subsystem.Channel) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.channels[ref] = channels
}

// Notify tells the host that a topic this subsystem owns has changed,
// outside any call and so in no lab. It carries no data: whoever shows
// that state reads it again through a capability. The topic is under one
// of the subsystem's namespaces. It does nothing when the host doesn't
// accept notifications. A change made while handling a call is announced
// with NotifyFrom.
func (h *Host) Notify(topic string) { h.notifyFrom("", topic) }

// NotifyFrom is Notify for a change made while handling the call ctx
// belongs to. The host is told which call, and so knows the lab the change
// happened in: the subsystems that subscribe to the topic are told there.
func (h *Host) NotifyFrom(ctx context.Context, topic string) {
	callID := currentCallID(ctx)
	h.notifyFrom(callID, topic)
}

func (h *Host) notifyFrom(callID, topic string) {
	h.mu.Lock()
	send, ok := h.send, h.notify
	h.mu.Unlock()
	if ok && send != nil {
		_ = send(subsystem.Envelope{Type: subsystem.MsgNotify, ID: callID, Topic: topic})
	}
}

// DeclareTypes tells the host every type this subsystem declares while it
// runs, beside the ones in its subsystem.yaml: the types only the running
// process knows, such as a catalog other bundles add to. Each call
// replaces the set the one before gave, so pass the whole set every time,
// and an empty one to declare nothing.
//
// Call it before Serve, or while handling Contributions, and the types
// are declared together with the subsystem's capabilities. Call it later
// and the host declares them when the message arrives; what waited on a
// type then becomes callable. A set the host refuses (a name another
// subsystem declared differently, a parent nobody declares) leaves the
// previous one in place, and the host logs why. It does nothing when the
// host doesn't accept types messages.
func (h *Host) DeclareTypes(types []subsystem.TypeDecl) {
	h.mu.Lock()
	h.types, h.declared = append([]subsystem.TypeDecl(nil), types...), true
	h.mu.Unlock()
	h.sendTypes()
}

// sendTypes sends the declared set, once the host has said it takes one.
func (h *Host) sendTypes() {
	h.mu.Lock()
	send, ok, types := h.send, h.typed && h.declared, h.types
	h.mu.Unlock()
	if ok && send != nil {
		_ = send(subsystem.Envelope{Type: subsystem.MsgTypes, Types: types})
	}
}

// Chunk sends one item on a stream channel of the call ctx belongs to. The
// channel is one declared for the capability with Channels. It does nothing
// when the host doesn't accept chunks, and fails when the item is larger
// than subsystem.MaxChunkBytes.
func (h *Host) Chunk(ctx context.Context, channel string, item any) error {
	data, err := json.Marshal(item)
	if err != nil {
		return err
	}
	if len(data) > subsystem.MaxChunkBytes {
		return fmt.Errorf("%w: a chunk of %d bytes is over the %d limit", subsystem.ErrInvalid, len(data), subsystem.MaxChunkBytes)
	}
	call, _ := ctx.Value(callIDKey{}).(*wireCall)
	h.mu.Lock()
	send, ok := h.send, h.streams
	h.mu.Unlock()
	if !ok || send == nil || call == nil || call.id == "" {
		return nil
	}
	call.mu.Lock()
	defer call.mu.Unlock()
	if call.chunks == nil {
		call.chunks = map[string]int64{}
	}
	seq := call.chunks[channel] + 1
	if err := send(subsystem.Envelope{Type: subsystem.MsgChunk, ID: call.id, Channel: channel, Seq: seq, Data: data}); err != nil {
		return err
	}
	call.chunks[channel] = seq
	return nil
}

type callIDKey struct{}

// wireCall serializes a call's chunk numbers with their writes.
type wireCall struct {
	id     string
	mu     sync.Mutex
	chunks map[string]int64
}

func withCallID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, callIDKey{}, &wireCall{id: id})
}

func currentCallID(ctx context.Context) string {
	if call, _ := ctx.Value(callIDKey{}).(*wireCall); call != nil {
		return call.id
	}
	return ""
}

// Log writes one record to the application's log, in a table the subsystem
// declared in subsystem.yaml or, when rec.Table is empty, its default table.
// Called with an invoke's context, the record is tied to that call. It does
// nothing when the host doesn't accept log messages, and never fails the
// caller.
func (h *Host) Log(ctx context.Context, rec subsystem.LogRecord) {
	h.mu.Lock()
	send, ok := h.send, h.logs
	h.mu.Unlock()
	if !ok || send == nil {
		return
	}
	callID := currentCallID(ctx)
	_ = send(subsystem.Envelope{Type: subsystem.MsgLog, ID: callID, Log: &rec})
}

// Call invokes one host capability (a declared requirement) through the
// host, under the current invoke's context.
func (h *Host) Call(ctx context.Context, ref string, in any) (json.RawMessage, error) {
	callID := currentCallID(ctx)
	if callID == "" {
		return nil, fmt.Errorf("%w: host call outside an invoke", subsystem.ErrUnavailable)
	}
	raw, err := json.Marshal(in)
	if err != nil {
		return nil, err
	}
	h.mu.Lock()
	h.seq++
	seq := h.seq
	key := fmt.Sprintf("%s/%d", callID, seq)
	ch := make(chan subsystem.Envelope, 1)
	h.waiters[key] = ch
	send := h.send
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		delete(h.waiters, key)
		h.mu.Unlock()
	}()
	if send == nil {
		return nil, fmt.Errorf("%w: subsystem transport not bound", subsystem.ErrUnavailable)
	}
	if err := send(subsystem.Envelope{Type: subsystem.MsgHostCall, ID: callID, Call: fmt.Sprint(seq), Capability: ref, Input: raw}); err != nil {
		// A host-call over the size limit is never written: this call
		// fails, and the subsystem goes on serving.
		var long *tooLong
		if errors.As(err, &long) {
			return nil, registry.Errorf(registry.Internal, "%s", subsystem.TooLarge("the input of the host-call "+ref, long.size).Message)
		}
		return nil, err
	}
	select {
	case <-h.gone:
		return nil, fmt.Errorf("%w: the host is no longer answering: the subsystem is stopping", subsystem.ErrUnavailable)
	case e := <-ch:
		if e.Error != nil {
			// Preserve the host's registry code so the child's own
			// registry (and the host's, on the way back) map it
			// identically to an in-process call.
			return nil, registry.Errorf(registry.Code(e.Error.Code), "%s", e.Error.Message)
		}
		return e.Output, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// CallInto is Call with the output decoded into out.
func (h *Host) CallInto(ctx context.Context, ref string, in, out any) error {
	raw, err := h.Call(ctx, ref, in)
	if err != nil {
		return err
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(raw, out)
}

// Unit is one group of capabilities in a subsystem binary.
type Unit interface {
	Capabilities() []registry.Capability
	Groups() []registry.Group
}

// ServeUnits serves every unit's capabilities and groups: the usual main
// of a subsystem binary.
func ServeUnits(name string, host *Host, units ...Unit) error {
	var caps []registry.Capability
	var groups [][]registry.Group
	for _, u := range units {
		caps = append(caps, u.Capabilities()...)
		groups = append(groups, u.Groups())
	}
	return Serve(name, caps, host, groups...)
}

// A call here is a job in the private registry, and a finished job keeps
// its whole result: for an hour by default, as a host's does for whoever
// asks for it later. Nobody asks a subsystem later: invoke waits for the
// job and sends its result at once, and the host keeps the job from then
// on. Kept an hour, a store answering a scan's file reads held every file
// it had served (19 GB of a 63 GB machine). A finished job is kept only
// long enough for its own invoke to have read it.
const (
	jobKeep      = 10 * time.Second
	jobKeepBytes = 32 << 20
)

// Serve runs the protocol on stdin/stdout until drain or EOF. caps and
// groups are served through a private registry so schemas, checks, jobs
// and progress behave exactly as they did in-process.
func Serve(name string, caps []registry.Capability, host *Host, groups ...[]registry.Group) error {
	reg := registry.New(registry.KeepJobs(jobKeep), registry.KeepJobBytes(jobKeepBytes))
	defer reg.Close()
	if err := reg.Add(caps...); err != nil {
		return err
	}
	for _, gs := range groups {
		if err := reg.AddGroup(gs...); err != nil {
			return err
		}
	}
	s := &server{reg: reg, host: host, out: os.Stdout, cancels: map[string]context.CancelFunc{}}
	// Drain, or the host closing stdin: answer the calls in flight, then
	// exit. Nothing is read after that, so a host-call they make fails.
	defer s.running.Wait()
	if host != nil {
		defer host.stopReading()
	}
	if host != nil {
		host.mu.Lock()
		host.send = s.send
		host.mu.Unlock()
	}
	lines := subsystem.NewLineReader(os.Stdin)
	for {
		line, err := lines.Next()
		var long *subsystem.OversizeLine
		switch {
		case errors.As(err, &long):
			// One line too long is passed over; the stream goes on.
			s.oversize(long)
			continue
		case err == io.EOF:
			return nil
		case err != nil:
			return err
		}
		var e subsystem.Envelope
		if json.Unmarshal(line, &e) != nil {
			continue
		}
		switch e.Type {
		case subsystem.MsgHello:
			if host != nil {
				host.mu.Lock()
				host.logs = slices.Contains(e.Features, subsystem.FeatureLog)
				host.notify = slices.Contains(e.Features, subsystem.FeatureNotify)
				host.streams = slices.Contains(e.Features, subsystem.FeatureStreams)
				host.typed = slices.Contains(e.Features, subsystem.FeatureTypes)
				host.mu.Unlock()
			}
			_ = s.send(subsystem.Envelope{Type: subsystem.MsgHello, Protocol: subsystem.ProtocolVersion,
				Token: os.Getenv("CRAGGY_SUBSYSTEM_TOKEN"), Name: name})
			// Types declared before Serve go out before anything is
			// described, so they are in place when the capabilities
			// that name them are registered.
			if host != nil {
				host.sendTypes()
			}
		case subsystem.MsgDescribe:
			_ = s.send(subsystem.Envelope{Type: subsystem.MsgDescribeReply, ID: e.ID, Capabilities: s.describe(), Groups: s.groups()})
		case subsystem.MsgHealth:
			_ = s.send(subsystem.Envelope{Type: subsystem.MsgHealthReply, ID: e.ID, Ready: s.ready()})
		case subsystem.MsgCancel:
			s.mu.Lock()
			cancel := s.cancels[e.ID]
			s.mu.Unlock()
			if cancel != nil {
				cancel()
			}
		case subsystem.MsgHostReply:
			if host != nil {
				host.mu.Lock()
				ch := host.waiters[e.ID+"/"+e.Call]
				host.mu.Unlock()
				if ch != nil {
					ch <- e
				}
			}
		case subsystem.MsgDrain:
			return nil
		case subsystem.MsgInvoke:
			// Registered here, not on the call's goroutine: a cancel or
			// a drain that is the very next message must find the call.
			ctx, cancel := context.WithCancel(context.Background())
			s.mu.Lock()
			s.cancels[e.ID] = cancel
			s.mu.Unlock()
			s.running.Go(func() {
				defer func() {
					s.mu.Lock()
					delete(s.cancels, e.ID)
					s.mu.Unlock()
					cancel()
				}()
				s.invoke(ctx, e)
			})
		}
	}
}

// oversize answers for a line from the host that was over the size limit
// and passed over. A host never writes one; if one arrives all the same,
// the call or the host-call it names is failed, so nothing waits for a
// message that will not be read.
func (s *server) oversize(long *subsystem.OversizeLine) {
	fields := long.Fields()
	switch id := fields["id"]; {
	case fields["type"] == subsystem.MsgInvoke && id != "":
		s.failed(id, subsystem.TooLarge("the invoke of "+fields["capability"], long.Size))
	case fields["type"] == subsystem.MsgHostReply && id != "" && s.host != nil:
		s.host.mu.Lock()
		ch := s.host.waiters[id+"/"+fields["call"]]
		s.host.mu.Unlock()
		if ch != nil {
			ch <- subsystem.Envelope{Type: subsystem.MsgHostReply, ID: id, Call: fields["call"],
				Error: subsystem.TooLarge("the answer to a host-call", long.Size)}
		}
	default:
		fmt.Fprintln(os.Stderr, "servekit: passed over "+long.Error())
	}
}

// tooLong is send's error for a message over the size limit, which was not
// written.
type tooLong struct{ size int64 }

func (e *tooLong) Error() string {
	return fmt.Sprintf("a message of %d bytes is over the %d limit and was not sent", e.size, subsystem.MaxMessageBytes)
}

type server struct {
	reg  *registry.Registry
	host *Host
	out  io.Writer
	wmu  sync.Mutex
	mu   sync.Mutex
	// cancels holds, for each call in flight, what a cancel message runs.
	cancels map[string]context.CancelFunc
	running sync.WaitGroup
}

// send writes one message as one line. A message over the size limit is
// never written: the protocol's rule is the sender's to keep, and what the
// message was for fails instead (answer, Host.Call).
func (s *server) send(e subsystem.Envelope) error {
	line, err := json.Marshal(e)
	if err != nil {
		return err
	}
	if len(line) > subsystem.MaxMessageBytes {
		return &tooLong{size: int64(len(line))}
	}
	s.wmu.Lock()
	defer s.wmu.Unlock()
	_, err = s.out.Write(append(line, '\n'))
	return err
}

// answer ends a call with its result. A result too large for one message
// ends the call with an error that says so, and the process goes on
// serving.
func (s *server) answer(e subsystem.Envelope, out json.RawMessage) {
	var long *tooLong
	if err := s.send(subsystem.Envelope{Type: subsystem.MsgResult, ID: e.ID, Output: out}); errors.As(err, &long) {
		s.failed(e.ID, subsystem.TooLarge("the result of "+e.Capability, long.size))
	}
}

// failed ends a call with a wire error as it stands.
func (s *server) failed(id string, ce *subsystem.CallError) {
	_ = s.send(subsystem.Envelope{Type: subsystem.MsgError, ID: id, Error: ce})
}

func (s *server) describe() []subsystem.Descriptor {
	var out []subsystem.Descriptor
	for _, entry := range s.reg.All() {
		d := entry.Descriptor()
		sd := subsystem.Descriptor{
			Name: d.Name, Version: d.Version, Title: d.Title, Description: d.Description,
			Input: d.Input, Output: d.Output, Effects: d.Effects, Tags: d.Tags,
			Supersedes: d.Supersedes, Requires: d.Requires, Long: d.Long,
		}
		if s.host != nil {
			s.host.mu.Lock()
			sd.Channels = s.host.channels[sd.Ref()]
			s.host.mu.Unlock()
		}
		for _, sub := range d.Accepts {
			sd.Accepts = append(sd.Accepts, subsystem.Subject{Type: sub.Type, Level: sub.Level})
		}
		for _, sub := range d.Emits {
			sd.Emits = append(sd.Emits, subsystem.Subject{Type: sub.Type, Level: sub.Level})
		}
		for _, ex := range d.Examples {
			sd.Examples = append(sd.Examples, subsystem.Example{Note: ex.Note, Input: ex.Input})
		}
		for _, dep := range d.Dependencies {
			sd.Dependencies = append(sd.Dependencies, subsystem.DependencyRef{Kind: dep.Kind, Name: dep.Name})
		}
		out = append(out, sd)
	}
	return out
}

func (s *server) groups() []subsystem.Group {
	var out []subsystem.Group
	for _, g := range s.reg.Groups() {
		out = append(out, subsystem.Group{Name: g.Name, Description: g.Description, LoadAlways: g.LoadAlways})
	}
	return out
}

// ready reports process liveness. Per-capability readiness (dependency
// and check outcomes) is evaluated host-side from the described
// Dependencies, exactly as for in-process capabilities, so a capability
// whose API key is unconfigured does not make its whole subsystem
// unready.
func (s *server) ready() bool { return true }

func (s *server) invoke(ctx context.Context, e subsystem.Envelope) {
	ctx = withCallID(ctx, e.ID)
	ctx = subsystem.WithHints(ctx, e.Hints)
	if e.Capability == subsystem.MigrateCapability {
		s.migrate(ctx, e)
		return
	}
	if e.Capability == subsystem.ContributionsCapability {
		s.contributions(ctx, e)
		return
	}
	if e.Capability == subsystem.ChangedCapability {
		s.changed(ctx, e)
		return
	}
	if s.host != nil && s.host.OnInvoke != nil {
		s.host.OnInvoke(ctx)
	}
	// Dependency and check outcomes are cached at registration; refresh
	// them per invoke so a setting the host just changed (synced through
	// OnInvoke) applies to this call, as it did in-process.
	s.reg.RefreshChecks(ctx)
	var cancel context.CancelFunc
	if e.DeadlineMS > 0 {
		ctx, cancel = context.WithTimeout(ctx, time.Duration(e.DeadlineMS)*time.Millisecond)
		defer cancel()
	}
	job, err := s.reg.Start(ctx, e.Capability, e.Input)
	if err != nil {
		s.fail(e.ID, err)
		return
	}
	// A cancel message ends ctx; the job is told, so its handler stops.
	stop := context.AfterFunc(ctx, job.Cancel)
	defer stop()
	// Forward every progress event field-for-field; the host owns job
	// state, sequence and coalescing on its side.
	forwarded := make(chan struct{})
	go func() {
		defer close(forwarded)
		for ev := range job.Events(ctx) {
			if ev.Update == nil {
				continue
			}
			u := ev.Update
			upd := &subsystem.Update{Stage: u.Stage, Message: u.Message, Done: u.Done, Total: u.Total, Unit: u.Unit}
			if u.Data != nil {
				if raw, err := json.Marshal(u.Data); err == nil {
					upd.Data = raw
				}
			}
			_ = s.send(subsystem.Envelope{Type: subsystem.MsgProgress, ID: e.ID, Progress: upd})
		}
	}()
	out, err := job.Wait(ctx)
	// Progress is ordered before the answer: the job has ended, so its
	// events have too, and each is on the wire before the result is.
	<-forwarded
	if err != nil {
		s.fail(e.ID, err)
		return
	}
	s.answer(e, out)
}

// migrate answers the reserved $migrate invoke with the subsystem's own
// migration. It is not a capability: nothing describes it and no one but
// the host can reach it.
func (s *server) migrate(ctx context.Context, e subsystem.Envelope) {
	if s.host == nil || s.host.Migrate == nil {
		s.fail(e.ID, registry.Errorf(registry.Invalid, "this subsystem declares a newer data version but has no migration"))
		return
	}
	var in subsystem.MigrateIn
	if err := json.Unmarshal(e.Input, &in); err != nil {
		s.fail(e.ID, registry.Errorf(registry.Invalid, "migrate input: %v", err))
		return
	}
	if err := s.host.Migrate(ctx, in.From, in.To); err != nil {
		s.fail(e.ID, err)
		return
	}
	_ = s.send(subsystem.Envelope{Type: subsystem.MsgResult, ID: e.ID, Output: json.RawMessage(`{}`)})
}

// changed answers the reserved $changed invoke. Like $migrate it is not a
// capability: only the host can reach it.
func (s *server) changed(ctx context.Context, e subsystem.Envelope) {
	if s.host == nil || s.host.Changed == nil {
		s.fail(e.ID, registry.Errorf(registry.Invalid, "this subsystem subscribes to topics but doesn't take their changes"))
		return
	}
	var in subsystem.ChangedIn
	if err := json.Unmarshal(e.Input, &in); err != nil {
		s.fail(e.ID, registry.Errorf(registry.Invalid, "changed input: %v", err))
		return
	}
	if err := s.host.Changed(ctx, in); err != nil {
		s.fail(e.ID, err)
		return
	}
	_ = s.send(subsystem.Envelope{Type: subsystem.MsgResult, ID: e.ID, Output: json.RawMessage(`{}`)})
}

// contributions answers the reserved $contributions invoke. Like $migrate
// it is not a capability: only the host can reach it.
func (s *server) contributions(ctx context.Context, e subsystem.Envelope) {
	if s.host == nil || s.host.Contributions == nil {
		s.fail(e.ID, registry.Errorf(registry.Invalid, "this subsystem declares kinds but doesn't take their contributions"))
		return
	}
	var in subsystem.ContributionsIn
	if err := json.Unmarshal(e.Input, &in); err != nil {
		s.fail(e.ID, registry.Errorf(registry.Invalid, "contributions input: %v", err))
		return
	}
	refused, err := s.host.Contributions(ctx, in.Kinds)
	if err != nil {
		s.fail(e.ID, err)
		return
	}
	out, err := json.Marshal(subsystem.ContributionsOut{Refused: refused})
	if err != nil {
		s.fail(e.ID, err)
		return
	}
	s.answer(e, out)
}

func (s *server) fail(id string, err error) {
	code := string(registry.CodeOf(err))
	msg := err.Error()
	if info := registry.Info(err); info != nil && info.Message != "" {
		msg = info.Message
	}
	_ = s.send(subsystem.Envelope{Type: subsystem.MsgError, ID: id,
		Error: &subsystem.CallError{Code: code, Message: msg}})
}

// stopReading is Serve no longer reading what the host sends.
func (h *Host) stopReading() {
	h.goneOnce.Do(func() { close(h.gone) })
}
