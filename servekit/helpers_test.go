package servekit

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"iter"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/craggy-io/capability-services/registry"
	subsystem "github.com/craggy-io/subsystem-sdk-go"
)

// calls answers every call with one reply and counts them.
type calls struct {
	reply string
	err   error
	n     int
	ref   string
	in    any
}

func (c *calls) Call(_ context.Context, ref string, in any) (json.RawMessage, error) {
	c.n, c.ref, c.in = c.n+1, ref, in
	return json.RawMessage(c.reply), c.err
}

func TestSettingsReadsTheKeysInOneCallAndKeepsThem(t *testing.T) {
	host := &calls{reply: `{"values":{"name":"ada","size":7,"half":1.5,"on":true,"empty":""}}`}
	settings := NewSettings(host, "name", "size")
	values, err := settings.Read(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	sent, _ := json.Marshal(host.in)
	if host.ref != SettingsValues || string(sent) != `{"keys":["name","size"]}` {
		t.Fatalf("called %s with %s", host.ref, sent)
	}
	if values.String("name", "x") != "ada" || values.String("empty", "x") != "x" || values.String("missing", "x") != "x" {
		t.Fatalf("strings: %v", values)
	}
	if values.Int("size", 1) != 7 || values.Int("half", 1) != 1 || values.Int("missing", 1) != 1 {
		t.Fatalf("integers: %v", values)
	}
	if !values.Bool("on", false) || !values.Bool("missing", true) {
		t.Fatalf("booleans: %v", values)
	}
	if n, err := values.IntIn("size", 1, 10); err != nil || n != 7 {
		t.Fatalf("IntIn in range = %d, %v", n, err)
	}
	if _, err := values.IntIn("size", 8, 10); registry.CodeOf(err) != registry.Unavailable {
		t.Fatalf("IntIn out of range = %v", err)
	}
	// Without Keep every Read asks; with it, one answer serves for a while.
	if _, _ = settings.Read(context.Background()); host.n != 2 {
		t.Fatalf("calls without Keep = %d", host.n)
	}
	settings.Keep(time.Minute)
	for range 3 {
		if _, err := settings.Read(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if host.n != 2 {
		t.Fatalf("calls with Keep = %d", host.n)
	}
	host.err = registry.Errorf(registry.Denied, "no")
	if _, err := NewSettings(host, "name").Read(context.Background()); registry.CodeOf(err) != registry.Denied {
		t.Fatalf("a refused read = %v", err)
	}
}

// page is what a generated …Out looks like for a read of bytes.
type page struct{ Data []byte }

func pageData(p page) []byte { return p.Data }

// pagesOf yields each text as a page, then fails with err if it is set,
// and counts the pages asked for.
func pagesOf(asked *int, err error, texts ...string) iter.Seq2[page, error] {
	return func(yield func(page, error) bool) {
		for _, text := range texts {
			*asked++
			if !yield(page{Data: []byte(text)}, nil) {
				return
			}
		}
		if err != nil {
			yield(page{}, err)
		}
	}
}

func TestReadPagesJoinsUpToTheLimit(t *testing.T) {
	var asked int
	got, err := ReadPages(pagesOf(&asked, nil, "abc", "def", "ghi"), pageData, 0)
	if err != nil || string(got) != "abcdefghi" {
		t.Fatalf("unbounded = %q, %v", got, err)
	}
	asked = 0
	got, err = ReadPages(pagesOf(&asked, nil, "abc", "def", "ghi"), pageData, 4)
	if err != nil || string(got) != "abcd" || asked != 2 {
		t.Fatalf("bounded = %q, %v after %d pages", got, err, asked)
	}
	failure := errors.New("the store is gone")
	if _, err := ReadPages(pagesOf(&asked, failure, "abc"), pageData, 0); !errors.Is(err, failure) {
		t.Fatalf("a failed page = %v", err)
	}
}

func TestPagesReaderAsksForAPageOnlyWhenItIsRead(t *testing.T) {
	var asked int
	r := PagesReader(pagesOf(&asked, nil, "abc", "def", "ghi"), pageData)
	if asked != 0 {
		t.Fatal("a page was asked for before the first Read")
	}
	buf := make([]byte, 2)
	if n, err := r.Read(buf); err != nil || string(buf[:n]) != "ab" || asked != 1 {
		t.Fatalf("first read = %q, %v after %d pages", buf[:n], err, asked)
	}
	rest, err := io.ReadAll(r)
	if err != nil || string(rest) != "cdefghi" {
		t.Fatalf("the rest = %q, %v", rest, err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}

	failure := errors.New("the store is gone")
	r = PagesReader(pagesOf(&asked, failure, "abc"), pageData)
	if got, err := io.ReadAll(r); string(got) != "abc" || !errors.Is(err, failure) {
		t.Fatalf("a failed page = %q, %v", got, err)
	}
	// Closing early stops asking.
	asked = 0
	r = PagesReader(pagesOf(&asked, nil, "abc", "def"), pageData)
	_, _ = r.Read(buf)
	_ = r.Close()
	if _, err := r.Read(buf); err == nil || asked != 1 {
		t.Fatalf("after Close: err %v, %d pages asked for", err, asked)
	}
}

func TestConcurrentChunksKeepWireOrder(t *testing.T) {
	h := NewHost()
	h.streams = true
	started := make(chan struct{})
	written := make(chan int64, 2)
	h.send = func(e subsystem.Envelope) error {
		if string(e.Data) == "1" {
			close(started)
			time.Sleep(20 * time.Millisecond)
		}
		written <- e.Seq
		return nil
	}
	ctx := withCallID(context.Background(), "call")
	var wg sync.WaitGroup
	send := func(n int) {
		if err := h.Chunk(ctx, "out", n); err != nil {
			t.Error(err)
		}
	}
	wg.Go(func() { send(1) })
	<-started
	wg.Go(func() { send(2) })
	wg.Wait()
	if got := []int64{<-written, <-written}; !slices.Equal(got, []int64{1, 2}) {
		t.Fatalf("on the wire: %v, want 1, 2", got)
	}
}
