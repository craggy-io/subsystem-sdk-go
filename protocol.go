// Package subsystem is the Go SDK for Craggy Harness subsystems: the wire
// types of the exchange protocol, shared by the host and by every provider.
// Package servekit, beside it, serves Go capabilities over that protocol.
//
// The protocol is defined by its JSON messages, not by these Go types, so a
// provider in any language can implement it. The language-neutral contract
// is sdk/spec.
package subsystem

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

// ProtocolVersion is subsystem exchange protocol v1: newline-delimited JSON
// over the child process's stdin/stdout. The wire schema is these JSON
// messages, not a Go interface or an RPC library, so any language that can
// read lines and write JSON can implement it. Stderr is diagnostics only.
const ProtocolVersion = 1

// HeaderWorkspace is the HTTP header carrying the workspace ID on calls to
// the Harness core.
const HeaderWorkspace = "Craggy-Workspace"

// MaxMessageBytes bounds one wire line in either direction (64 MiB). A
// capability result crosses as a single JSON line.
const MaxMessageBytes = 64 << 20

// Message types on the wire.
const (
	MsgHello         = "hello"          // both directions: negotiate
	MsgDescribe      = "describe"       // host -> subsystem
	MsgDescribeReply = "describe-reply" // subsystem -> host
	MsgInvoke        = "invoke"         // host -> subsystem
	MsgProgress      = "progress"       // subsystem -> host, per call
	MsgResult        = "result"         // subsystem -> host, per call
	MsgError         = "error"          // subsystem -> host, per call
	MsgHostCall      = "host-call"      // subsystem -> host: nested call
	MsgHostReply     = "host-reply"     // host -> subsystem: nested result
	MsgCancel        = "cancel"         // host -> subsystem, per call
	MsgHealth        = "health"         // host -> subsystem
	MsgHealthReply   = "health-reply"   // subsystem -> host
	MsgDrain         = "drain"          // host -> subsystem: finish, then exit
	MsgLog           = "log"            // subsystem -> host: one log record
	MsgNotify        = "notify"         // subsystem -> host: a topic it owns changed
	MsgChunk         = "chunk"          // subsystem -> host, per call: one item on a stream channel
	MsgTypes         = "types"          // subsystem -> host: the types it declares while it runs
)

// Features a host lists in its hello. A subsystem sends a feature's
// messages only to a host that listed it.
const (
	// FeatureLog: the host accepts log messages.
	FeatureLog = "log"
	// FeatureNotify: the host accepts notify messages.
	FeatureNotify = "notify"
	// FeatureStreams: the host accepts chunk messages.
	FeatureStreams = "streams"
	// FeatureTypes: the host accepts types messages.
	FeatureTypes = "types"
)

// MaxChunkBytes bounds the data of one chunk (1 MiB). Larger output is
// stored by its owner and the channel carries references to it.
const MaxChunkBytes = 1 << 20

// Envelope is one wire line. Exactly the fields for Type are set.
type Envelope struct {
	Type string `json:"type"`
	// ID correlates a request and its replies. Call IDs are host-chosen.
	ID string `json:"id,omitempty"`

	// Hello.
	Protocol int      `json:"protocol,omitempty"`
	Token    string   `json:"token,omitempty"`
	Name     string   `json:"name,omitempty"`
	Features []string `json:"features,omitempty"`

	// Describe reply.
	Capabilities []Descriptor `json:"capabilities,omitempty"`
	Groups       []Group      `json:"groups,omitempty"`

	// Invoke / host-call.
	Capability string          `json:"capability,omitempty"`
	Input      json.RawMessage `json:"input,omitempty"`
	// Hints carry host call-context values, keyed by name. The host sets them; a subsystem cannot forge them
	// for its own invokes.
	Hints      map[string]json.RawMessage `json:"hints,omitempty"`
	DeadlineMS int64                      `json:"deadlineMs,omitempty"`
	Call       string                     `json:"call,omitempty"` // nested-call correlation within ID
	Output     json.RawMessage            `json:"output,omitempty"`
	Error      *CallError                 `json:"error,omitempty"`
	Progress   *Update                    `json:"progress,omitempty"`
	// Log is a log message's record. Its ID, when set, is the call the
	// record belongs to.
	Log         *LogRecord `json:"log,omitempty"`
	Ready       bool       `json:"ready,omitempty"`
	Description string     `json:"description,omitempty"`

	// Notify: the topic that changed. It is under one of the subsystem's
	// namespaces. A notify says that something changed and never what;
	// readers fetch the new state through a capability.
	Topic string `json:"topic,omitempty"`

	// Chunk: one item on a stream channel of the call ID names. Channel is
	// one the capability described, Seq counts that channel's chunks from
	// 1, and Data is the item.
	Channel string          `json:"channel,omitempty"`
	Seq     int64           `json:"seq,omitempty"`
	Data    json.RawMessage `json:"data,omitempty"`

	// Types: every type the subsystem declares while it runs, beside the
	// ones in its subsystem.yaml. Each message replaces the set the one
	// before it gave; none, or an empty list, declares nothing.
	Types []TypeDecl `json:"types,omitempty"`
}

// TypeDecl is one type a subsystem adds to the host's shared taxonomy: a
// kind of content or data it produces or works on. It is written under
// types in subsystem.yaml, for what is known when the subsystem is
// written, and sent in a types message, for what is known only to the
// running process.
//
// With no Version it declares the type Name. With a Version it declares
// version N of a record type, which a capability names as Name@N in what
// it accepts and emits. In the taxonomy that is the type Name.vN under an
// abstract Name, exactly as a capability's versions are listed.
type TypeDecl struct {
	Name string `json:"name" yaml:"name"`
	// Version is 1 or more for a versioned type, and absent otherwise.
	Version int `json:"version,omitempty" yaml:"version,omitempty"`
	// Parents are the types this one is a kind of. They may be another
	// owner's. A versioned type is also a kind of its unversioned Name.
	Parents     []string `json:"parents,omitempty" yaml:"parents,omitempty"`
	Description string   `json:"description,omitempty" yaml:"description,omitempty"`
	// Abstract says the type only groups others. A versioned type is
	// never abstract.
	Abstract bool `json:"abstract,omitempty" yaml:"abstract,omitempty"`
}

// TypeName is the name a declaration has in the taxonomy: Name, or
// Name.vN for version N.
func (t TypeDecl) TypeName() string {
	if t.Version > 0 {
		return fmt.Sprintf("%s.v%d", t.Name, t.Version)
	}
	return t.Name
}

// SubjectTypeName is the taxonomy name of a type as a capability names it
// in what it accepts and emits: name, or name@N for version N of a record
// type, which is the type name.vN. ok is false when the version isn't a
// whole number of 1 or more.
func SubjectTypeName(subject string) (name string, ok bool) {
	base, version, versioned := strings.Cut(subject, "@")
	if !versioned {
		return subject, subject != ""
	}
	if base == "" || version == "" || version[0] == '0' {
		return "", false
	}
	for _, r := range version {
		if r < '0' || r > '9' {
			return "", false
		}
	}
	return base + ".v" + version, true
}

// Channel is one stream channel a capability may send chunks on while a
// call runs: output that arrives in pieces, such as rows as they are found.
type Channel struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	// Items is the JSON Schema of one chunk's data.
	Items json.RawMessage `json:"items,omitempty"`
}

// Chunk is one item a call sent on a stream channel.
type Chunk struct {
	Channel string          `json:"channel"`
	Seq     int64           `json:"seq"`
	Data    json.RawMessage `json:"data"`
}

// LogRecord is one record a subsystem writes to the application's log. The
// host adds the time, the subsystem's identity and, from the call the
// message names, the lab, caller and call IDs; a subsystem can't set those.
type LogRecord struct {
	// Table is one of the tables the subsystem declared in subsystem.yaml.
	// Empty means the subsystem's own default table.
	Table string `json:"table,omitempty"`
	// Level is debug, info, warn or error. Empty means info.
	Level   string `json:"level,omitempty"`
	Message string `json:"message"`
	// ErrorCode is a stable code when the record reports a failure.
	ErrorCode string `json:"errorCode,omitempty"`
	// DurationUS is how long the work took, in microseconds.
	DurationUS int64 `json:"durationUs,omitempty"`
	// Fields holds the table's custom fields and metrics by name. A key
	// the table doesn't declare is kept with the record as an extra.
	Fields map[string]any `json:"fields,omitempty"`
}

// CallError is a failed call's wire error. Code is a registry error code
// (invalid, not_found, unavailable, denied, internal, ...); the host maps
// unknown codes to internal.
type CallError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *CallError) Error() string { return e.Code + ": " + e.Message }

// Group is one registry group a subsystem's capabilities belong to,
// mirroring registry.Group.
type Group struct {
	Name        string `json:"name"`
	Description string `json:"description"`
	LoadAlways  bool   `json:"loadAlways,omitempty"`
}

// DependencyRef is one external prerequisite's public part (kind+name),
// mirroring registry.DependencyRef.
type DependencyRef struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
}

// Subject is one content type a capability accepts or emits, mirroring
// registry.Subject. Type is a type in the shared taxonomy by name, or
// name@N for version N of a record type (SubjectTypeName).
type Subject struct {
	Type  string `json:"type"`
	Level string `json:"level,omitempty"`
}

// Example is one sample input, mirroring registry.Example.
type Example struct {
	Note  string          `json:"note,omitempty"`
	Input json.RawMessage `json:"input"`
}

// Descriptor is one capability a subsystem provides, as Describe reports
// it. It carries every registry.Capability field that can cross a process
// boundary, so a migrated capability is indistinguishable in the host
// registry: same schemas, effects, tags (policy views), subjects (gate
// kind matching) and supersession.
type Descriptor struct {
	Name        string          `json:"name"`
	Version     int             `json:"version"`
	Title       string          `json:"title,omitempty"`
	Description string          `json:"description,omitempty"`
	Input       json.RawMessage `json:"input,omitempty"`  // JSON Schema object
	Output      json.RawMessage `json:"output,omitempty"` // JSON Schema
	Effects     []string        `json:"effects,omitempty"`
	Tags        []string        `json:"tags,omitempty"`
	Supersedes  []string        `json:"supersedes,omitempty"`
	Requires    []string        `json:"requires,omitempty"` // outbound refs, name@version
	Accepts     []Subject       `json:"accepts,omitempty"`
	Emits       []Subject       `json:"emits,omitempty"`
	// Dependencies are external prerequisites (kind+name only); the
	// host's dependency resolver evaluates them, exactly as for an
	// in-process capability.
	Dependencies []DependencyRef `json:"dependencies,omitempty"`
	Examples     []Example       `json:"examples,omitempty"`
	Long         bool            `json:"long,omitempty"`
	// Channels are the stream channels a call may send chunks on.
	Channels []Channel `json:"channels,omitempty"`
}

// Ref is the name@version identity of a descriptor.
func (d Descriptor) Ref() string { return fmt.Sprintf("%s@%d", d.Name, d.Version) }

// Update is one progress report, mirroring registry.Update field for field.
// Done and Total describe only the named Stage, in Unit; Total == 0 means
// unknown. A stage change may reset the counters.
type Update struct {
	Stage   string          `json:"stage,omitempty"`
	Message string          `json:"message,omitempty"`
	Done    int64           `json:"done,omitempty"`
	Total   int64           `json:"total,omitempty"`
	Unit    string          `json:"unit,omitempty"`
	Data    json.RawMessage `json:"data,omitempty"`
}

// Hint keys the host sets on every invoke. A subsystem reads them with Hint
// and cannot set them itself.
const (
	// HintWorkspace is the ID of the workspace the call belongs to, as a JSON
	// string. It is absent for a call outside any workspace, and always absent
	// for a capability whose scope is profile, global, or host.
	HintWorkspace = "workspace"
	// HintLab is the deprecated transitional alias for HintWorkspace.
	HintLab = "lab"
	// HintDataDir is the folder, as a JSON string, that holds the
	// subsystem's private data for this call: the lab's folder when the
	// call is in a lab, the profile's outside one, and the machine's for a
	// capability whose scope is global. It exists.
	HintDataDir = "dataDir"
	// HintSharedDataDir is the folder, as a JSON string, that holds the
	// subsystem's private data its profile keeps across labs. It is set
	// for a subsystem whose subsystem.yaml says data: {shared: true}: on
	// every call outside a lab, where it is the same folder as
	// HintDataDir, and on a call in a lab only when the lab's manifest
	// joins the subsystem's shared data. A lab that doesn't is kept to its
	// own folder. It exists.
	HintSharedDataDir = "sharedDataDir"
	// HintBlobPoolDir is the folder, as a JSON string, that holds the
	// subsystem's profile-wide immutable content-addressed blob pool. It is set
	// on every call — including isolated and ephemeral trial labs — of a
	// subsystem whose subsystem.yaml says data: {blobPool: true}. It exists.
	HintBlobPoolDir = "blobPoolDir"
	// HintImports are the other labs' folders of this subsystem the call's
	// lab imports, read-only, as a JSON array of {lab, seq, dataDir}: seq
	// is the point in the other lab's work the import is fixed at, 0 for
	// all of it. The lab's manifest lists them; absent when it lists none.
	HintImports = "imports"
	// HintCaller is who the call is made for, as a JSON Caller. It is
	// absent when the host doesn't know.
	HintCaller = "caller"
)

// Caller is who a call is made for, as the host knows them: the value of
// HintCaller. The host sets it from its own record of the call; nothing a
// subsystem or a call's input says can change it.
type Caller struct {
	// ID names the caller: "user:local" for the person at the app,
	// "agent:<name>" for an agent, "script:<file>" for a script.
	ID string `json:"id"`
	// Kind is user, agent, script or service.
	Kind string `json:"kind,omitempty"`
	// Account is the account that caller is signed in as, when the host
	// has verified one.
	Account string `json:"account,omitempty"`
	// Parent is who started this caller: the person behind an agent.
	Parent *Caller `json:"parent,omitempty"`
	// Via is the bundle ID of the subsystem that made this call through
	// the host, when one did. The caller is still whoever that
	// subsystem was itself called for.
	Via string `json:"via,omitempty"`
	// Run is the run the caller acts in, when it acts in one: for an
	// agent working a round of a loop run, that loop run (the root every
	// round of it shares).
	Run string `json:"run,omitempty"`
}

// Person is the caller at the top of the chain: the one who started
// everything this call is part of.
func (c Caller) Person() Caller {
	for c.Parent != nil {
		c = *c.Parent
	}
	return c
}

// MigrateCapability is the reserved name a host invokes, before a new
// version of a subsystem serves anything, to have it bring one private data
// folder up to its declared data version. The input is MigrateIn, and the
// folder is the invoke's HintDataDir. A subsystem never describes it, so it
// is not a capability anyone else can call.
const MigrateCapability = "$migrate"

// MigrateIn is the input of MigrateCapability.
type MigrateIn struct {
	// From is the data version the folder is at, and To the version the
	// subsystem declared in subsystem.yaml.
	From int `json:"from"`
	To   int `json:"to"`
}

// ChangedCapability is the reserved name a host invokes to tell a
// subsystem that a topic it subscribes to, under subscribes in its
// subsystem.yaml, was announced by another subsystem. The input is
// ChangedIn. The lab hint is the lab the change happened in, absent when it
// happened in none, and there is no caller hint. The output is ignored.
// Several changes of one topic in one lab may arrive as one. A subsystem
// never describes it.
const ChangedCapability = "$changed"

// ChangedIn is the input of ChangedCapability. It says that something
// changed, never what: read what is needed through a capability.
type ChangedIn struct {
	// Topic is the topic that was announced.
	Topic string `json:"topic"`
	// Source is the bundle ID of the subsystem that announced it.
	Source string `json:"source"`
}

// ContributionsCapability is the reserved name a host invokes to hand a
// subsystem the content other bundles contribute to the kinds it declares
// in subsystem.yaml. The input is ContributionsIn: the whole set, for every
// kind the subsystem owns, each time. The host sends it before a new
// instance registers anything, and again whenever the set changes. The
// output is ContributionsOut. A subsystem never describes it.
const ContributionsCapability = "$contributions"

// ContributionsIn is the input of ContributionsCapability.
type ContributionsIn struct {
	// Kinds has one entry for every kind the subsystem declares, in the
	// order it declares them, including a kind nothing contributes to.
	Kinds []ContributedKind `json:"kinds"`
}

// ContributedKind is everything contributed to one kind.
type ContributedKind struct {
	Kind          string        `json:"kind"` // name@version
	Contributions []Contributed `json:"contributions"`
}

// Contributed is one contribution: a file from another bundle that the host
// has parsed and found valid by the kind's schema.
type Contributed struct {
	Bundle string `json:"bundle"` // the bundle it comes from
	ID     string `json:"id"`     // unique within the kind
	Digest string `json:"digest"` // sha256:<hex> of the file
	// Content is the file as JSON, whether it was written as JSON or YAML.
	// For a kind whose format is text it is the whole file as one JSON
	// string, which Text returns.
	Content json.RawMessage `json:"content"`
	// Assets are the assets the contribution lists in its bundle.yaml, as
	// files the host wrote out. Read them; never write to them.
	Assets []ContributedAsset `json:"assets,omitempty"`
}

// ContributedAsset is one asset of a contribution.
type ContributedAsset struct {
	// Path is the asset's path as its bundle declares it, with '/'
	// separators.
	Path string `json:"path"`
	// File is the absolute path, on this machine, of the file that holds
	// the asset's bytes. It stays where it is for as long as the bundle it
	// came from is unchanged.
	File string `json:"file"`
}

// Text is the content of a contribution to a kind whose format is text.
func (c Contributed) Text() (string, error) {
	var text string
	if err := json.Unmarshal(c.Content, &text); err != nil {
		return "", fmt.Errorf("%w: contribution %s/%s is not text", ErrInvalid, c.Bundle, c.ID)
	}
	return text, nil
}

// Asset is the file holding the asset the contribution's bundle declares
// at path.
func (c Contributed) Asset(path string) (file string, ok bool) {
	for _, a := range c.Assets {
		if a.Path == path {
			return a.File, true
		}
	}
	return "", false
}

// ContributionsOut is the output of ContributionsCapability. With nothing
// refused the subsystem now uses exactly the set it was sent. With anything
// refused it goes on using the set it had, and the host fails the change
// that altered it.
type ContributionsOut struct {
	Refused []RefusedContribution `json:"refused,omitempty"`
}

// RefusedContribution says why the owner of a kind won't take one
// contribution that is valid by the schema.
type RefusedContribution struct {
	Kind    string `json:"kind"`
	Bundle  string `json:"bundle"`
	ID      string `json:"id"`
	Problem string `json:"problem"`
}

type hintsKey struct{}

// WithHints attaches host call-context hints to ctx for the next invoke.
func WithHints(ctx context.Context, hints map[string]json.RawMessage) context.Context {
	return context.WithValue(ctx, hintsKey{}, hints)
}

// Hints returns every hint attached to ctx, for the host to send with an
// invoke.
func Hints(ctx context.Context) map[string]json.RawMessage {
	hints, _ := ctx.Value(hintsKey{}).(map[string]json.RawMessage)
	return hints
}

// Hint returns one hint the host attached to this call's context.
func Hint(ctx context.Context, key string) (json.RawMessage, bool) {
	hints, _ := ctx.Value(hintsKey{}).(map[string]json.RawMessage)
	v, ok := hints[key]
	return v, ok
}

// ValidCapabilityName mirrors the registry's dotted lower-case rule without
// importing it: segments of [a-z0-9-_], at least one dot.
func ValidCapabilityName(name string) bool {
	if name == "" || !strings.Contains(name, ".") {
		return false
	}
	for _, seg := range strings.Split(name, ".") {
		if seg == "" {
			return false
		}
		for _, r := range seg {
			if (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '-' && r != '_' {
				return false
			}
		}
	}
	return true
}

// NamespaceOf is a capability name's first segment: the unit of ownership.
func NamespaceOf(name string) string {
	if i := strings.IndexByte(name, '.'); i >= 0 {
		return name[:i]
	}
	return name
}

// ParseRef splits name@version; a bare name means version 1.
func ParseRef(ref string) (string, int, error) {
	name, version := ref, 1
	if i := strings.LastIndexByte(ref, '@'); i >= 0 {
		name = ref[:i]
		if _, err := fmt.Sscan(ref[i+1:], &version); err != nil || version < 1 {
			return "", 0, fmt.Errorf("%w: ref %q", ErrInvalid, ref)
		}
	}
	if !ValidCapabilityName(name) {
		return "", 0, fmt.Errorf("%w: capability name %q", ErrInvalid, name)
	}
	return name, version, nil
}
