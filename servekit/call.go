package servekit

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	"github.com/craggy-io/capability-services/registry"
	subsystem "github.com/craggy-io/subsystem-sdk-go"
)

// Workspace is the workspace the call belongs to, or "" for a call outside any
// workspace. The host sets it; a subsystem can't.
func Workspace(ctx context.Context) string {
	if ws := hintString(ctx, subsystem.HintWorkspace); ws != "" {
		return ws
	}
	return hintString(ctx, subsystem.HintLab)
}

// Lab is a deprecated alias for Workspace.
func Lab(ctx context.Context) string { return Workspace(ctx) }

// DataDir is the folder holding the subsystem's private data for this
// call: the lab's when the call is in a lab, the shared one otherwise. It
// exists. The host sets it; a subsystem can't.
func DataDir(ctx context.Context) string { return hintString(ctx, subsystem.HintDataDir) }

// SharedDataDir is the folder holding the subsystem's private data that
// every lab shares, whatever lab the call is in. It is "" unless the
// subsystem's subsystem.yaml says data: {shared: true}. The host sets it;
// a subsystem can't.
func SharedDataDir(ctx context.Context) string {
	return hintString(ctx, subsystem.HintSharedDataDir)
}

// BlobPoolDir is the folder holding the subsystem's profile-wide immutable
// content-addressed blob pool. It is "" unless the subsystem's subsystem.yaml
// says data: {blobPool: true}. The host sets it on every call, including
// isolated and ephemeral trial labs; a subsystem can't.
func BlobPoolDir(ctx context.Context) string {
	return hintString(ctx, subsystem.HintBlobPoolDir)
}

// Caller is who the call is made for: the person, an agent with the
// person as its parent, or a script, and through which subsystem the call
// came when another subsystem made it. ok is false when the host didn't
// say. The host sets it; a subsystem can't, and it is never read from a
// call's input.
func Caller(ctx context.Context) (caller subsystem.Caller, ok bool) {
	raw, ok := subsystem.Hint(ctx, subsystem.HintCaller)
	if !ok || json.Unmarshal(raw, &caller) != nil || caller.ID == "" {
		return subsystem.Caller{}, false
	}
	return caller, true
}

func hintString(ctx context.Context, key string) string {
	raw, ok := subsystem.Hint(ctx, key)
	if !ok {
		return ""
	}
	var s string
	_ = json.Unmarshal(raw, &s)
	return s
}

// Read reads the whole content a reference names, through its owner. The
// owner's read capability (<owner>.read) must be one the calling
// capability declared under Requires, and the owner decides whether this
// call may read it. It fails with the code conflict when the content is no
// longer what the reference named.
func (h *Host) Read(ctx context.Context, ref subsystem.Reference) ([]byte, error) {
	var content bytes.Buffer
	for {
		var page subsystem.ReadOut
		in := subsystem.ReadIn{ID: ref.ID, Offset: int64(content.Len()), Limit: subsystem.MaxReadBytes}
		if err := h.CallInto(ctx, ref.Owner+".read", in, &page); err != nil {
			return nil, err
		}
		if page.Digest != ref.Digest {
			return nil, registry.Errorf(registry.Conflict, "%s no longer has the content the reference named", ref.ID)
		}
		content.Write(page.Data)
		if page.EOF || len(page.Data) == 0 {
			break
		}
	}
	sum := sha256.Sum256(content.Bytes())
	if "sha256:"+hex.EncodeToString(sum[:]) != ref.Digest {
		return nil, registry.Errorf(registry.Conflict, "%s was read with a different digest than its reference", ref.ID)
	}
	return content.Bytes(), nil
}
