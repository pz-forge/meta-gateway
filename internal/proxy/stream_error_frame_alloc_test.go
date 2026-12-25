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

// TestNormalizeStreamErrorFramesPlainChunksCheap guards the hot-path
// allocation fix. A plain/error-free SSE chunk used to cost ~29 allocations
// (JSON decode into a map, per-event copy, string conversion); a 300-chunk
// stream was ~8,700 allocations / ~717KB. Now the common chunk is passed
// through after a few small allocs.
func TestNormalizeStreamErrorFramesPlainChunksCheap(t *testing.T) {
	if raceInstrumented {
		t.Skip("allocation-count assertion is inflated by -race instrumentation")
	}
	const chunks = 300
	unit := []byte("data: {\"id\":\"chatcmpl-abc\",\"object\":\"chat.completion.chunk\"," +
		"\"created\":1735000000,\"model\":\"gpt-5.1\"," +
		"\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hello world\"},\"finish_reason\":null}]}\n\n")

	allocs := testing.AllocsPerRun(3, func() {
		src := &chunkReader{data: bytes.Repeat(unit, chunks), size: len(unit)}
		if _, err := io.ReadAll(normalizeStreamErrorFrames(src)); err != nil {
			t.Fatalf("read: %v", err)
		}
	})
	// Before the fix: ~8,700. After: ~900. Keep a wide margin for runtime noise.
	if allocs > 3000 {
		t.Fatalf("allocations for a %d-chunk plain stream = %.0f, want <= 3000 "+
			"(per-chunk JSON decode/copy regressed)", chunks, allocs)
	}
}
