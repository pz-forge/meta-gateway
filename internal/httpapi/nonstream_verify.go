package httpapi

import (
	"bytes"
	"io"
)

// nonStreamVerifyLimit is how much of a non-stream success body the relay holds
// in memory so it can prove the upstream finished sending before it commits a
// 2xx to the caller. Chat completions are JSON objects that comfortably fit; a
// response larger than this is streamed through untouched, exactly as before.
const nonStreamVerifyLimit = 1 << 20 // 1 MiB

// bufferSmallBody reads up to limit bytes from body.
//
// The relay writes the upstream status line to the caller before it copies the
// body, so a body that dies halfway is already beyond saving: the caller has a
// 200 and half a JSON object, which no SDK can parse, and the request cannot be
// retried because headers are committed. Reading the body first lets the relay
// turn that case into a plain 502 that the caller (or an SDK) can retry, and
// nothing has been written yet.
//
// Return contract:
//   - tooLarge: the body is bigger than limit. The caller must relay the bytes
//     it already has plus the rest of body, unchanged.
//   - err != nil: the body ended early (connection reset, truncation, short
//     Content-Length). The caller must not commit a 2xx.
//   - otherwise body is complete and the returned slice is the whole response.
func bufferSmallBody(body io.Reader, limit int) (data []byte, err error, tooLarge bool) {
	buf := make([]byte, 0, 64<<10)
	chunk := make([]byte, 32<<10)
	for {
		n, readErr := body.Read(chunk)
		if n > 0 {
			if len(buf)+n > limit {
				// Over the verification budget: hand back what we have so the
				// caller can stitch it to the unread remainder and stream it out.
				return append(buf, chunk[:n]...), nil, true
			}
			buf = append(buf, chunk[:n]...)
		}
		if readErr != nil {
			if readErr == io.EOF {
				return buf, nil, false
			}
			return buf, readErr, false
		}
	}
}

// replayableBody rebuilds a body reader over a fully buffered response.
func replayableBody(data []byte) io.ReadCloser {
	return io.NopCloser(bytes.NewReader(data))
}
