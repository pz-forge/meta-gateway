package adapters

// toolCallDeltaStartsAnotherCall reports whether a streamed tool-call delta
// opens a different call than the one already assembled for the same upstream
// index.
//
// OpenAI-compatible upstreams normally give each parallel call its own index,
// but some reuse one index (often 0, or omit the index entirely) and identify
// calls only by id. Without this check the second call's argument fragments
// are appended to the first block — corrupting both tool inputs — or dropped
// once the first block has been closed. An id on a fragment is authoritative
// once an upstream id was seen; a different function name after arguments
// started also starts a new call (covers id-less reuse), while a name arriving
// after an id-less first fragment is adopted by that block.
func toolCallDeltaStartsAnotherCall(prevID string, prevIDFromUpstream, prevArgsStarted bool, prevName string, call chatStreamToolCall) bool {
	if call.ID != "" && prevIDFromUpstream && prevID != call.ID {
		return true
	}
	if call.Function != nil && call.Function.Name != "" && prevName != "" &&
		call.Function.Name != prevName && prevArgsStarted {
		return true
	}
	return false
}
