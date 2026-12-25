package proxy

import (
	"bytes"
	"io"
	"runtime"
	"testing"
)

// TestStreamErrorNormalizerReusesReadBuffer guards the reusable read-buffer
// change. Before it, every Read from the upstream allocated a fresh 32KB
// buffer, so a 200-chunk stream cost ~6.4MB of garbage just for the read
// buffer. The buffer now lives on the normalizer, so a stream costs one 32KB
// buffer regardless of chunk count.
//
// The assertion measures allocated bytes (not allocation count) because the
// per-event processing path legitimately allocates one small slice per event,
// which would drown out the read-buffer savings in a count-based check.
func TestStreamErrorNormalizerReusesReadBuffer(t *testing.T) {
	if raceInstrumented {
		t.Skip("allocation assertion is inflated by -race instrumentation")
	}
	const chunks = 300
	unit := []byte("data: {\"id\":\"c1\",\"choices\":[{\"delta\":{\"content\":\"hello\"},\"finish_reason\":null}],\"error\":null}\n\n")
	payload := bytes.Repeat(unit, chunks)

	const streams = 4
	var m0, m1 runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&m0)
	for i := 0; i < streams; i++ {
		src := &chunkReader{data: payload, size: len(unit)}
		if _, err := io.ReadAll(normalizeStreamErrorFrames(src)); err != nil {
			t.Fatalf("read: %v", err)
		}
	}
	runtime.ReadMemStats(&m1)

	perStream := (m1.TotalAlloc - m0.TotalAlloc) / streams
	// Before the fix this is ~chunks*32KB (~9.6MB); after it is a few hundred KB.
	limit := uint64(chunks) * 32 * 1024 / 2
	if perStream > limit {
		t.Fatalf("allocated %d bytes per stream, want <= %d (read buffer not reused, "+
			"chunks*32KB would be %d)", perStream, limit, uint64(chunks)*32*1024)
	}
}
