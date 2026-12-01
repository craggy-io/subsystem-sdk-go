package subsystem

import (
	"bufio"
	"errors"
	"io"
	"strings"
	"testing"
)

// A line over the limit is reported once, with what it was, and the lines
// after it are read as if it had not been there.
func TestALineTooLongIsPassedOverAndReadingGoesOn(t *testing.T) {
	big := `{"type":"result","id":"7","output":{"text":"` + strings.Repeat("x", 300<<10) + `"}}`
	exact := strings.Repeat("y", 100<<10)
	in := `{"type":"hello"}` + "\r\n" + big + "\n\n" + exact + "\n" + `{"type":"health","id":"2"}`
	l := &LineReader{r: bufio.NewReaderSize(strings.NewReader(in), 64<<10), max: 100 << 10}

	next := func() (string, error) {
		line, err := l.Next()
		return string(line), err
	}
	if line, err := next(); err != nil || line != `{"type":"hello"}` {
		t.Fatalf("first line = %q, %v", line, err)
	}
	_, err := next()
	var long *OversizeLine
	if !errors.As(err, &long) {
		t.Fatalf("the long line = %v, want an OversizeLine", err)
	}
	if long.Size != int64(len(big)) || len(long.Head) != oversizeHead {
		t.Errorf("size %d of %d, head of %d", long.Size, len(big), len(long.Head))
	}
	if f := long.Fields(); f["type"] != "result" || f["id"] != "7" {
		t.Errorf("fields = %v, want the type and the id", f)
	}
	if line, err := next(); err != nil || line != "" {
		t.Fatalf("the blank line = %q, %v", line, err)
	}
	// A line of exactly the limit is allowed.
	if line, err := next(); err != nil || line != exact {
		t.Fatalf("the line at the limit: %d bytes, %v", len(line), err)
	}
	if line, err := next(); err != nil || line != `{"type":"health","id":"2"}` {
		t.Fatalf("the last line, which has no newline = %q, %v", line, err)
	}
	if _, err := next(); err != io.EOF {
		t.Fatalf("after the last line = %v, want io.EOF", err)
	}
}

// What a line too long was is read from its start, as far as that goes.
func TestOversizeFieldsStopAtWhatIsLarge(t *testing.T) {
	for head, want := range map[string]map[string]string{
		`{"type":"host-call","id":"3","capability":"a.b@1","input":{"blob":"AAAA`: {"type": "host-call", "id": "3", "capability": "a.b@1"},
		`{"type":"host-reply","id":"3","call":"2","output":{"data":"AAAA`:         {"type": "host-reply", "id": "3", "call": "2"},
		`{"output":{"big":"AAAA`: {},
		`not json at all`:        {},
		`{"type":"resu`:          {},
	} {
		got := (&OversizeLine{Head: []byte(head)}).Fields()
		if len(got) != len(want) {
			t.Errorf("%s: fields = %v, want %v", head, got, want)
		}
		for k, v := range want {
			if got[k] != v {
				t.Errorf("%s: %s = %q, want %q", head, k, got[k], v)
			}
		}
	}
}

func TestTooLargeSaysWhatHowBigAndTheLimit(t *testing.T) {
	err := TooLarge("the result of example.big@1", 70<<20)
	for _, part := range []string{"the result of example.big@1", "73400320", "67108864", "64 MiB"} {
		if !strings.Contains(err.Message, part) {
			t.Errorf("%q doesn't say %q", err.Message, part)
		}
	}
	if err.Code != "internal" {
		t.Errorf("code = %q", err.Code)
	}
}
