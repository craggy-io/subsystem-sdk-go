package subsystem

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
)

// The size rule of the protocol (sdk/spec, "A message is at most 64 MiB"):
// a sender never writes a message over MaxMessageBytes, and fails the call
// the message belonged to instead; a receiver that meets one anyway passes
// over it up to its newline and goes on reading, because one line that is
// too long says nothing about the lines after it.

// oversizeHead is how much of a line that is too long a reader keeps, to
// say what the line was.
const oversizeHead = 4 << 10

// TooLarge is the error of a call whose message would be over
// MaxMessageBytes: what is the message (a capability's result, a
// host-call's input), and size its length in bytes. Its code is internal:
// the call asked for nothing wrong, and its answer can't be carried.
func TooLarge(what string, size int64) *CallError {
	return &CallError{Code: "internal", Message: fmt.Sprintf(
		"%s is %d bytes, over the %d bytes (64 MiB) one protocol message may be; large content is stored by its owner and passed by reference, in ranges or as a file",
		what, size, MaxMessageBytes)}
}

// OversizeLine is the error LineReader.Next returns for a line longer than
// MaxMessageBytes. The line has been passed over: the next call to Next
// reads the line after it.
type OversizeLine struct {
	// Size is the line's length in bytes, without its newline.
	Size int64
	// Head is the start of the line.
	Head []byte
}

func (e *OversizeLine) Error() string {
	return fmt.Sprintf("a line of %d bytes, over the %d bytes (64 MiB) one protocol message may be", e.Size, MaxMessageBytes)
}

// Fields are the message's leading top-level fields whose values are
// strings, as far as the kept start of the line shows them: its type, id,
// capability and call when the sender wrote them before anything large, as
// the SDKs do. It is a best effort; a field that isn't there was not found.
func (e *OversizeLine) Fields() map[string]string {
	out := map[string]string{}
	dec := json.NewDecoder(bytes.NewReader(e.Head))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return out
	}
	for {
		key, err := dec.Token()
		if err != nil {
			return out
		}
		name, ok := key.(string)
		if !ok {
			return out
		}
		value, err := dec.Token()
		if err != nil {
			return out
		}
		switch v := value.(type) {
		case string:
			out[name] = v
		case json.Delim:
			// An object or an array: what is large starts here.
			return out
		}
	}
}

// LineReader reads the lines of one direction of the protocol. Unlike a
// bufio.Scanner, a line over MaxMessageBytes doesn't end the stream: it is
// reported once, as an *OversizeLine, and reading goes on with the next.
type LineReader struct {
	r   *bufio.Reader
	max int
	buf []byte
}

// NewLineReader reads protocol lines from r.
func NewLineReader(r io.Reader) *LineReader {
	return &LineReader{r: bufio.NewReaderSize(r, 64<<10), max: MaxMessageBytes}
}

// Next returns the next line without its newline, valid until the next
// call. It returns io.EOF when the stream has ended, an *OversizeLine for a
// line that was too long and has been passed over, and any other error of
// the stream as it is.
func (l *LineReader) Next() ([]byte, error) {
	l.buf = l.buf[:0]
	var size int64
	var over *OversizeLine
	for {
		frag, err := l.r.ReadSlice('\n')
		ended := err == nil
		if ended {
			frag = frag[:len(frag)-1]
		}
		size += int64(len(frag))
		switch {
		case over != nil:
			// Passing over the rest of a line already too long.
		case size > int64(l.max):
			head := append(l.buf, frag...)
			over = &OversizeLine{Head: bytes.Clone(head[:min(len(head), oversizeHead)])}
			l.buf = nil // a buffer grown to the limit is not kept
		default:
			l.buf = append(l.buf, frag...)
		}
		if err == bufio.ErrBufferFull {
			continue
		}
		if over != nil && (ended || err == io.EOF) {
			over.Size = size
			return nil, over
		}
		if err == io.EOF && size > 0 {
			return l.buf, nil // a last line without a newline
		}
		if err != nil {
			return nil, err
		}
		return bytes.TrimSuffix(l.buf, []byte("\r")), nil
	}
}
