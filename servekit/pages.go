package servekit

import (
	"io"
	"iter"
)

// ReadPages joins the bytes of a paged read, stopping once it holds limit
// bytes: the result is never longer than limit, and a limit of zero or
// less is no bound. pages is what a generated client's …Pages function
// returns (internal/hostclient), and data picks the bytes out of one page:
//
//	data, err := servekit.ReadPages(
//		hostclient.ArtifactsContentPages(ctx, host, hostclient.ArtifactsContentIn{ArtifactId: id, Limit: 65536}),
//		func(p hostclient.ArtifactsContentOut) []byte { return p.Data }, 64<<20)
//
// Each page is as large as the input asks for, so the last one read may
// reach past limit; what is past it is dropped. To tell a read that was cut
// short from one that fitted, ask for one byte more than is acceptable.
// The first page that fails ends the read with its error.
func ReadPages[Page any](pages iter.Seq2[Page, error], data func(Page) []byte, limit int64) ([]byte, error) {
	var out []byte
	for page, err := range pages {
		if err != nil {
			return nil, err
		}
		out = append(out, data(page)...)
		if limit > 0 && int64(len(out)) >= limit {
			return out[:limit], nil
		}
	}
	return out, nil
}

// PagesReader streams the bytes of a paged read, so content of any size is
// read without being held whole: a page is asked for only when the one
// before it has been read. Nothing is called until the first Read, and the
// context the pages were made with must stay live while it is read. Close
// it when done, which stops asking; a failed page shows as Read's error.
func PagesReader[Page any](pages iter.Seq2[Page, error], data func(Page) []byte) io.ReadCloser {
	return &pagesReader[Page]{pages: pages, data: data}
}

type pagesReader[Page any] struct {
	pages iter.Seq2[Page, error]
	data  func(Page) []byte
	next  func() (Page, error, bool)
	stop  func()
	rest  []byte
	err   error
}

func (r *pagesReader[Page]) Read(into []byte) (int, error) {
	for len(r.rest) == 0 {
		if r.err != nil {
			return 0, r.err
		}
		if r.next == nil {
			r.next, r.stop = iter.Pull2(r.pages)
		}
		page, err, more := r.next()
		switch {
		case !more:
			r.err = io.EOF
		case err != nil:
			r.err = err
		default:
			r.rest = r.data(page)
		}
	}
	n := copy(into, r.rest)
	r.rest = r.rest[n:]
	return n, nil
}

func (r *pagesReader[Page]) Close() error {
	if r.stop != nil {
		r.stop()
	}
	r.rest, r.err = nil, io.ErrClosedPipe
	return nil
}
