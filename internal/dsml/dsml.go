// Package dsml repairs malformed DSML tool-call markup that some upstream
// models (notably deepseek-v4.1-flash) occasionally emit instead of a proper
// tool_calls array.
//
// Background: the model is supposed to hand back tool calls as structured
// `tool_calls`. Occasionally — typically deep into a long agentic context — it
// instead writes the calls as literal DSML text whose *first* invoke is missing
// its opening tags, leaving orphan closing tags followed by otherwise complete
// invoke blocks. The upstream's own parser cannot recognise the fragment (no
// opening `<…calls>`), so it passes the whole thing through as plain text — in
// both `reasoning_content` and `content` — with finish_reason=stop and no
// tool_calls. The downstream agent then sees only prose, executes nothing, and
// the turn stalls.
//
// This package recovers the complete invoke blocks and turns them back into a
// standard tool_calls array so the agent can proceed. It deliberately only
// touches responses that carry the DSML marker *and* lack tool_calls *and*
// finished with stop/empty — everything else is left byte-for-byte intact.
package dsml

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

// marker is the invariant fragment every DSML tag contains: "<U+FF5C>DSML<U+FF5C>".
// The full-width vertical line (U+FF5C) is written with an escape so the source
// stays ASCII-safe.
const marker = "\uFF5CDSML\uFF5C"

var markerBytes = []byte(marker)

// Tag fragments built from the marker. The space after the closing control
// token is significant (e.g. "<" + marker + " invoke name=\"...\"").
const (
	invokeOpenPrefix = "<" + marker + " invoke name=\""
	invokeClose      = "</" + marker + " invoke>"
	paramOpenPrefix  = "<" + marker + " parameter name=\""
	paramCloseTag    = "</" + marker + " parameter>"
)

// ContainsMarker reports whether s carries any DSML tag fragment.
func ContainsMarker(s string) bool { return strings.Contains(s, marker) }

// ContainsMarkerBytes reports whether b carries any DSML tag fragment.
func ContainsMarkerBytes(b []byte) bool { return bytes.Contains(b, markerBytes) }

// toolCall is one recovered call.
type toolCall struct {
	name   string
	params map[string]any
}

// RepairCompletion inspects a complete chat.completion JSON body and, when it
// carries a malformed DSML tool call, rewrites it into a standard tool_calls
// message. It returns (original, false) for anything it should not touch:
// non-JSON, no DSML marker, an existing tool_calls array, or a finish_reason
// other than stop/empty. When the marker is present but no invoke can be
// recovered it still strips the dangling tags (keeping the leading prose) and
// reports changed=true so the raw markup never reaches the client.
func RepairCompletion(raw []byte) ([]byte, bool) {
	if !ContainsMarkerBytes(raw) {
		return raw, false
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var root map[string]any
	if err := dec.Decode(&root); err != nil {
		return raw, false
	}
	choices, ok := root["choices"].([]any)
	if !ok || len(choices) == 0 {
		return raw, false
	}
	changed := false
	for _, c := range choices {
		choice, ok := c.(map[string]any)
		if !ok {
			continue
		}
		if fr, _ := choice["finish_reason"].(string); fr != "" && fr != "stop" {
			continue
		}
		msg, ok := choice["message"].(map[string]any)
		if !ok {
			continue
		}
		if tc, ok := msg["tool_calls"].([]any); ok && len(tc) > 0 {
			continue
		}
		content, _ := msg["content"].(string)
		reasoning, _ := msg["reasoning_content"].(string)
		source := content
		if !ContainsMarker(source) {
			source = reasoning
		}
		if !ContainsMarker(source) {
			continue
		}
		changed = true
		calls := parseInvokes(source)
		if len(calls) > 0 {
			msg["tool_calls"] = buildToolCalls(calls)
			choice["finish_reason"] = "tool_calls"
		}
		msg["content"] = proseBeforeDSML(content)
		if _, has := msg["reasoning_content"]; has || proseBeforeDSML(reasoning) != "" {
			msg["reasoning_content"] = proseBeforeDSML(reasoning)
		}
	}
	if !changed {
		return raw, false
	}
	out, err := json.Marshal(root)
	if err != nil {
		return raw, false
	}
	return out, true
}

// proseBeforeDSML returns everything before the first DSML tag, trimmed. When
// there is no tag it returns s unchanged.
func proseBeforeDSML(s string) string {
	idx := firstMarkerStart(s)
	if idx < 0 {
		return s
	}
	return strings.TrimRight(s[:idx], " \t\r\n")
}

// firstMarkerStart returns the byte index where the first DSML *tag* begins
// (including a leading '<' or '</'), or -1.
func firstMarkerStart(s string) int {
	i := strings.Index(s, marker)
	if i < 0 {
		return -1
	}
	for i > 0 && (s[i-1] == '<' || s[i-1] == '/') {
		i--
	}
	return i
}

// parseInvokes extracts every complete "<…invoke name="X">…</…invoke>" block
// from source. Incomplete leading fragments (the malformation this package
// exists for) are simply skipped; later complete blocks are still recovered.
func parseInvokes(source string) []toolCall {
	var calls []toolCall
	pos := 0
	for {
		start := strings.Index(source[pos:], invokeOpenPrefix)
		if start < 0 {
			break
		}
		start += pos
		nameStart := start + len(invokeOpenPrefix)
		nameEnd := strings.IndexByte(source[nameStart:], '"')
		if nameEnd < 0 {
			break
		}
		nameEnd += nameStart
		name := source[nameStart:nameEnd]
		// Advance past the opening tag's closing '>'.
		openEnd := strings.IndexByte(source[nameEnd:], '>')
		if openEnd < 0 {
			break
		}
		openEnd += nameEnd
		bodyStart := openEnd + 1
		closeIdx := strings.Index(source[bodyStart:], invokeClose)
		if closeIdx < 0 {
			break
		}
		closeIdx += bodyStart
		body := source[bodyStart:closeIdx]
		calls = append(calls, toolCall{name: name, params: parseParams(body)})
		pos = closeIdx + len(invokeClose)
	}
	return calls
}

// parseParams extracts every parameter block inside an invoke body. Values are
// taken raw (quotes, newlines, $() and all) up to the closing tag — never split
// by line.
func parseParams(body string) map[string]any {
	params := map[string]any{}
	pos := 0
	for {
		start := strings.Index(body[pos:], paramOpenPrefix)
		if start < 0 {
			break
		}
		start += pos
		nameStart := start + len(paramOpenPrefix)
		nameEnd := strings.IndexByte(body[nameStart:], '"')
		if nameEnd < 0 {
			break
		}
		nameEnd += nameStart
		name := body[nameStart:nameEnd]
		openEnd := strings.IndexByte(body[nameEnd:], '>')
		if openEnd < 0 {
			break
		}
		openEnd += nameEnd
		attrs := body[nameEnd:openEnd]
		valueStart := openEnd + 1
		closeIdx := strings.Index(body[valueStart:], paramCloseTag)
		if closeIdx < 0 {
			break
		}
		closeIdx += valueStart
		value := body[valueStart:closeIdx]
		params[name] = paramValue(attrs, value)
		pos = closeIdx + len(paramCloseTag)
	}
	return params
}

// paramValue types a parameter using its string="…" attribute. string="true"
// (the common case) keeps the raw text; string="false" tries to decode it as a
// JSON number/bool; a missing attribute defaults to a string.
func paramValue(attrs, value string) any {
	if strings.Contains(attrs, `string="false"`) {
		var decoded any
		dec := json.NewDecoder(strings.NewReader(value))
		dec.UseNumber()
		if err := dec.Decode(&decoded); err == nil {
			return decoded
		}
	}
	return value
}

// buildToolCalls renders recovered calls into the OpenAI tool_calls shape with
// stable, gateway-generated ids.
func buildToolCalls(calls []toolCall) []any {
	out := make([]any, len(calls))
	for i, call := range calls {
		args, err := json.Marshal(call.params)
		if err != nil {
			args = []byte("{}")
		}
		out[i] = map[string]any{
			"id":   fmt.Sprintf("call_dsml_%d", i),
			"type": "function",
			"function": map[string]any{
				"name":      call.name,
				"arguments": string(args),
			},
		}
	}
	return out
}
