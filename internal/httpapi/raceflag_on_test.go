//go:build race

package httpapi

// raceInstrumented reports whether this test binary was built with -race.
// Allocation-count assertions are not meaningful under the race detector,
// which instruments every memory access and inflates per-op allocations.
const raceInstrumented = true
