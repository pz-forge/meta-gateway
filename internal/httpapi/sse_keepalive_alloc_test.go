package httpapi

import (
	"io"
	"net/http/httptest"
	"testing"
	"time"
)

// chunkReader yields one fixed-size chunk per Read so a stream of N chunks
// forces N Read calls (bytes.Reader would coalesce them into a single read).
type chunkReader struct {
	chunk []byte
	left  int
}

func (r *chunkReader) Read(p []byte) (int, error) {
	if r.left <= 0 {
		return 0, io.EOF
	}
	r.left--
	return copy(p, r.chunk), nil
}

// TestCopySSEWithKeepaliveReusesBuffers guards the pooled read-buffer change.
// Before pooling, copySSEWithKeepalive allocated a fresh 32KB buffer on every
// Read, so a 200-chunk stream produced ~200 large allocations. With the pool
// the per-stream allocation count stays tiny.
func TestCopySSEWithKeepaliveReusesBuffers(t *testing.T) {
	if raceInstrumented {
		t.Skip("allocation-count assertion is inflated by -race instrumentation")
	}
	const chunks = 200
	payload := []byte("data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\n")
	rec := httptest.NewRecorder()

	allocs := testing.AllocsPerRun(5, func() {
		rec.Body.Reset()
		_, _ = copySSEWithKeepalive(rec, &chunkReader{chunk: payload, left: chunks}, time.Hour, nil)
	})
	if allocs > float64(chunks/4) {
		t.Fatalf("allocations per stream = %.0f, want <= %d (buffer pool not effective)", allocs, chunks/4)
	}
}

func BenchmarkCopySSEWithKeepalive(b *testing.B) {
	const chunks = 200
	payload := []byte("data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\n")
	rec := httptest.NewRecorder()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rec.Body.Reset()
		_, _ = copySSEWithKeepalive(rec, &chunkReader{chunk: payload, left: chunks}, time.Hour, nil)
	}
}
