package adapters

import (
	"bufio"
	"errors"
)

// MaxSSELineBytes bounds a single SSE line held in memory. Upstream events are
// small JSON chunks; a broken or hostile stream that never sends '\n' would
// otherwise grow bufio's accumulator until the process runs out of memory.
const MaxSSELineBytes = 1 << 20

// ErrSSELineTooLong is returned once a line exceeds the given limit. The bytes
// read so far are returned alongside it so callers that passthrough raw data
// can still forward them.
var ErrSSELineTooLong = errors.New("sse line exceeds size limit")

// ReadSSELine reads one '\n'-terminated line from r, capping buffering at max
// bytes. It returns bufio.ErrBufferFull-free semantics: a complete line is
// returned with err == nil, EOF is reported with any partial trailing bytes.
func ReadSSELine(r *bufio.Reader, max int) ([]byte, error) {
	var buf []byte
	for {
		chunk, err := r.ReadSlice('\n')
		if len(chunk) > 0 {
			if len(buf)+len(chunk) > max {
				return append(buf, chunk...), ErrSSELineTooLong
			}
			buf = append(buf, chunk...)
		}
		if err == bufio.ErrBufferFull {
			continue
		}
		return buf, err
	}
}
