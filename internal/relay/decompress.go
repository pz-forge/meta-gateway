package relay

import (
	"bufio"
	"compress/gzip"
	"io"
	"net/http"
	"strings"
)

// gzipMagic is the two-byte header every gzip member starts with.
var gzipMagic = []byte{0x1f, 0x8b}

// decodeUpstreamBody unwraps a gzip response body and drops the Content-Encoding
// / Content-Length headers that described the compressed framing.
//
// net/http already decompresses the responses it asked to compress, so an
// upstream that honours Accept-Encoding normally arrives here as plain bytes
// with those headers already gone. The case this exists for is the opposite
// one: an upstream that compresses unconditionally and says so. `gzip always;`
// in an nginx block in front of a relay is the textbook example — the client
// never advertised gzip, the proxy in front of it did not either, yet the body
// is compressed and Content-Encoding: gzip is set.
//
// Those bytes are fine for a client that reads Response.Header, but this
// gateway parses response bodies itself in several places: usage metering reads
// the body to count tokens, and the forced-stream path aggregates an upstream
// SSE stream into one JSON answer. Handed compressed bytes, both see garbage —
// metering silently counts nothing and aggregation fails a request that the
// upstream actually completed, turning a healthy channel into a 502.
//
// Decoding here fixes every consumer at once, since this is the only place a
// Result is built. The decoder is only used when the body really starts with
// the gzip magic bytes, so a header that lies about its encoding cannot eat
// bytes: no Peek, no loss. Other encodings (br, zstd) are left alone — the body
// still reaches the client intact and the client's own decoder handles it; we
// simply cannot parse it, which is no worse than today.
func decodeUpstreamBody(resp *http.Response, header http.Header) (io.ReadCloser, bool) {
	if resp.Uncompressed {
		return resp.Body, false
	}
	if !strings.EqualFold(strings.TrimSpace(header.Get("Content-Encoding")), "gzip") {
		return resp.Body, false
	}
	buffered := bufio.NewReader(resp.Body)
	magic, err := buffered.Peek(len(gzipMagic))
	if err != nil || string(magic) != string(gzipMagic) {
		// Not really gzip. Hand back the buffered reader so nothing Peek already
		// pulled from the socket is lost.
		return &readerCloser{Reader: buffered, Closer: resp.Body}, false
	}
	decoded, err := gzip.NewReader(buffered)
	if err != nil {
		return &readerCloser{Reader: buffered, Closer: resp.Body}, false
	}
	header.Del("Content-Encoding")
	header.Del("Content-Length")
	return &decodedBody{decoded: decoded, source: resp.Body}, true
}

// readerCloser pairs a reader with the socket it drains.
type readerCloser struct {
	io.Reader
	io.Closer
}

// decodedBody closes both the gzip decoder and the underlying response body.
// A truncated gzip member surfaces as io.ErrUnexpectedEOF from Read, which is
// the behaviour the rest of the pipeline expects from a cut-off upstream.
type decodedBody struct {
	decoded io.Reader
	source  io.ReadCloser
}

func (b *decodedBody) Read(p []byte) (int, error) {
	return b.decoded.Read(p)
}

func (b *decodedBody) Close() error {
	sourceErr := b.source.Close()
	if closer, ok := b.decoded.(io.Closer); ok {
		_ = closer.Close()
	}
	return sourceErr
}
