package subsystem

import (
	"crypto/sha256"
	"encoding/hex"
)

// Reference names a durable result that a subsystem holds, so that large
// content travels by name and not inside a call's result. The subsystem that
// issued it serves it: a caller reads it through that subsystem's read
// capability, and the owner decides on every read whether the caller may.
// A reference alone grants nothing.
type Reference struct {
	// Type is a type in the host's shared taxonomy, such as stored.text.
	Type string `json:"type"`
	// Owner is the capability namespace of the subsystem that holds the
	// content: its read capability is <owner>.read.
	Owner string `json:"owner"`
	// ID is the owner's identifier for the content.
	ID string `json:"id"`
	// Digest is "sha256:<hex>" of the content, so a reader can tell
	// whether what it reads is what the reference named.
	Digest string `json:"digest"`
	// Size is the content's length in bytes.
	Size int64 `json:"size"`
	// Workspace is the workspace the content belongs to, or empty for shared
	// content. The owner refuses a read from another workspace.
	Workspace string `json:"workspace,omitempty"`
	// Lab is the deprecated transitional alias for Workspace.
	Lab string `json:"lab,omitempty"`
}

// ReferenceTo names content a subsystem has just stored: it fills in the
// digest and the size from the content itself.
func ReferenceTo(typ, owner, id string, content []byte, workspace string) Reference {
	sum := sha256.Sum256(content)
	return Reference{Type: typ, Owner: owner, ID: id, Digest: "sha256:" + hex.EncodeToString(sum[:]), Size: int64(len(content)), Workspace: workspace, Lab: workspace}
}

// MaxReadBytes is the most one read returns. Larger content is read in
// ranges.
const MaxReadBytes = 1 << 20

// ReadIn is the input of an owner's read capability, <owner>.read.
type ReadIn struct {
	ID string `json:"id"`
	// Offset is where to start, in bytes.
	Offset int64 `json:"offset,omitempty"`
	// Limit is the most bytes to return. Zero, or more than MaxReadBytes,
	// means MaxReadBytes.
	Limit int64 `json:"limit,omitempty"`
}

// ReadOut is the output of an owner's read capability.
type ReadOut struct {
	// Data is the bytes read. In JSON it is base64.
	Data []byte `json:"data"`
	// EOF reports that the read reached the end of the content.
	EOF bool `json:"eof"`
	// Size and Digest are the whole content's, so a reader paging through
	// it can check it is still reading what the reference named.
	Size   int64  `json:"size"`
	Digest string `json:"digest"`
}

// ListIn is the input of an owner's list capability, <owner>.list.
type ListIn struct {
	// Type, when set, keeps only content of that type.
	Type string `json:"type,omitempty"`
}

// ListOut is the output of an owner's list capability.
type ListOut struct {
	Items []Reference `json:"items"`
}
