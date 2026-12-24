package proxy

import (
	"bytes"
	"io"
	"sync"
	"time"
)

// prematureTruncationCooldown is how long a route member is cooled after it
// silently clipped a response short of the client's output budget.
const prematureTruncationCooldown = 5 * time.Minute

// truncationScanTail is how many bytes of the previous read are kept so a
// marker split across two reads is still matched.
const truncationScanTail = 128

// newPrematureTruncationBody wraps the downstream response body and inspects
// it while the relay copies it to the client. A successful response can still
// be visibly cut short when an upstream enforces a smaller output ceiling of
// its own: it reports finish_reason "length" while the client asked for no cap
// (or for more tokens than were delivered). Completion tokens come from the
// usage block the relay emits (completion_tokens / output_tokens), so the
// callback fires at EOF, once the stream's final usage chunk has been seen.
func newPrematureTruncationBody(src io.ReadCloser, requestedMaxOutput int, onTruncated func(completionTokens int)) io.ReadCloser {
	return &prematureTruncationBody{src: src, requested: requestedMaxOutput, onTruncated: onTruncated}
}

type prematureTruncationBody struct {
	src         io.ReadCloser
	requested   int
	onTruncated func(completionTokens int)
	mu          sync.Mutex
	tail        []byte
	sawLimit    bool
	completion  int
	finished    bool
}

func (b *prematureTruncationBody) Read(p []byte) (int, error) {
	n, err := b.src.Read(p)
	if n > 0 {
		b.scan(p[:n])
	}
	if err != nil {
		b.finish()
	}
	return n, err
}

func (b *prematureTruncationBody) Close() error {
	b.finish()
	return b.src.Close()
}

func (b *prematureTruncationBody) scan(data []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	buf := data
	if len(b.tail) > 0 {
		joined := make([]byte, 0, len(b.tail)+len(data))
		joined = append(joined, b.tail...)
		joined = append(joined, data...)
		buf = joined
	}
	if !b.sawLimit && truncationLimitMarker(buf) {
		b.sawLimit = true
	}
	if n := maxNumericJSONField(buf, "completion_tokens"); n > b.completion {
		b.completion = n
	}
	if n := maxNumericJSONField(buf, "output_tokens"); n > b.completion {
		b.completion = n
	}
	if len(buf) >= truncationScanTail {
		b.tail = append(b.tail[:0], buf[len(buf)-truncationScanTail:]...)
	} else {
		b.tail = append(b.tail[:0], buf...)
	}
}

func (b *prematureTruncationBody) finish() {
	b.mu.Lock()
	if b.finished {
		b.mu.Unlock()
		return
	}
	b.finished = true
	sawLimit := b.sawLimit
	completion := b.completion
	requested := b.requested
	cb := b.onTruncated
	b.mu.Unlock()
	if cb == nil || !sawLimit {
		return
	}
	// An output-limit stop is only a defect when the upstream stopped short of
	// what the client allowed. With an explicit client cap we need the metered
	// completion count to tell "honoured the cap" from "silently capped lower";
	// without usage there is no evidence, so stay conservative.
	if requested > 0 && (completion == 0 || completion >= requested) {
		return
	}
	cb(completion)
}

// truncationLimitMarker reports whether buf carries an output-limit stop for
// any downstream protocol the gateway speaks.
func truncationLimitMarker(buf []byte) bool {
	return jsonFieldMatchesValue(buf, "finish_reason", "length") ||
		jsonFieldMatchesValue(buf, "stop_reason", "max_tokens") ||
		jsonFieldMatchesValue(buf, "reason", "max_output_tokens") ||
		jsonFieldMatchesValue(buf, "finishReason", "MAX_TOKENS")
}

func skipJSONSpace(buf []byte, i int) int {
	for i < len(buf) && (buf[i] == ' ' || buf[i] == '\t' || buf[i] == '\n' || buf[i] == '\r') {
		i++
	}
	return i
}

// jsonFieldMatchesValue scans raw JSON/SSE bytes for a string field that has
// the given value. It is deliberately tolerant: the value may sit anywhere in
// the chunk (SSE data lines, nested objects), and whitespace around the colon
// is skipped.
func jsonFieldMatchesValue(buf []byte, field, value string) bool {
	needle := []byte(`"` + field + `"`)
	want := []byte(`"` + value + `"`)
	for {
		i := bytes.Index(buf, needle)
		if i < 0 {
			return false
		}
		rest := buf[i+len(needle):]
		j := skipJSONSpace(rest, 0)
		if j < len(rest) && rest[j] == ':' {
			j = skipJSONSpace(rest, j+1)
			if bytes.HasPrefix(rest[j:], want) {
				return true
			}
		}
		buf = rest
	}
}

// maxNumericJSONField returns the largest non-negative integer stored in the
// given numeric JSON field anywhere in buf (0 when absent).
func maxNumericJSONField(buf []byte, field string) int {
	needle := []byte(`"` + field + `"`)
	best := 0
	for {
		i := bytes.Index(buf, needle)
		if i < 0 {
			return best
		}
		rest := buf[i+len(needle):]
		j := skipJSONSpace(rest, 0)
		if j < len(rest) && rest[j] == ':' {
			j = skipJSONSpace(rest, j+1)
			n, digits := 0, 0
			for j < len(rest) && rest[j] >= '0' && rest[j] <= '9' && digits < 9 {
				n = n*10 + int(rest[j]-'0')
				j++
				digits++
			}
			if digits > 0 && n > best {
				best = n
			}
		}
		buf = rest
	}
}
