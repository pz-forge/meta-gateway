// Responses-API stream reshaping: chat.completion.chunk SSE in, Responses
// SSE events out. The wrapper emits the canonical event sequence OpenAI
// Responses streaming clients (Codex, the OpenAI SDK wire_api=responses)
// expect, including the terminal response.completed that carries the whole
// answer and its usage.
//
// Two contracts matter to those clients and are easy to get wrong:
//   - the terminal events are authoritative. A client renders the deltas for
//     responsiveness, then replaces the item with what output_item.done /
//     response.completed say. Terminal events that carry no text therefore
//     blank out the message the user just watched stream in.
//   - function calls are output items too. Dropping delta.tool_calls leaves an
//     agentic client with an empty answer and no call to execute.
package adapters

import (
	"bytes"
	"encoding/json"
	"io"
	"sort"
	"strings"
	"time"
)

// streamedToolCall is one function call being streamed, assembled from the
// chat deltas that reference the same tool-call index.
type streamedToolCall struct {
	outputIndex int
	itemID      string
	callID      string
	// callIDFromUpstream distinguishes an id sent by the upstream from the
	// generated "call_..." placeholder (see toolCallDeltaStartsAnotherCall).
	callIDFromUpstream bool
	name               string
	args               strings.Builder
	sentArgs           int
	custom             bool
	announced          bool
}

// ChatStreamToResponsesStream converts an OpenAI chat SSE body into the
// OpenAI Responses SSE event contract.
type ChatStreamToResponsesStream struct {
	streamSource
	frames sseFrameReader

	pending bytes.Buffer

	respID       string
	msgID        string
	model        string
	started      int64
	seq          int
	preambleSent bool
	finished     bool
	completed    bool
	usage        map[string]any

	// outputText accumulates every streamed text delta. The terminal events
	// (output_text.done / content_part.done / output_item.done and the
	// response.completed document) are authoritative for Responses clients:
	// they replace what was rendered during the stream, so an empty text there
	// blanks the answer the user just watched arrive.
	outputText strings.Builder

	// Output items are numbered in the order they first appear on the stream:
	// the assistant message (allocated lazily, only once text shows up) and one
	// function_call item per tool-call index. msgIndex is -1 until allocated.
	msgIndex        int
	msgAnnounced    bool
	nextOutputIndex int
	toolCalls       []*streamedToolCall
	toolCallByIndex map[int]*streamedToolCall

	// customTools holds the Responses "custom" (freeform) tool names from the
	// request. Chat upstreams see those tools as single-string functions
	// (see responsesToolsToChat); calls for them are streamed back as
	// custom_tool_call items instead of function_call items.
	customTools map[string]bool

	// Chat upstreams stream their scratchpad as delta.reasoning_content (or
	// delta.reasoning). Responses clients render it as a reasoning output item
	// with one summary part (response.reasoning_summary_* events), the same
	// shape OpenAI sends for reasoning models. Allocated lazily in first-seen
	// order like the message item.
	reasoningIndex     int
	reasoningItemID    string
	reasoningAnnounced bool
	reasoningText      strings.Builder

	// Chat upstreams signal a declined answer through delta.refusal (a string
	// streamed instead of content). Responses clients render that as a message
	// item whose content part is {"type":"refusal","refusal":...}, announced
	// lazily in first-seen order and streamed with response.refusal.delta /
	// .done events.
	refusalIndex     int
	refusalItemID    string
	refusalAnnounced bool
	refusalText      strings.Builder

	// sawFinish records that the upstream chat stream actually reached a
	// terminal marker — a choice finish_reason or [DONE]. Without it the stream
	// was cut off mid-flight: finish() must report response.failed and never
	// fabricate response.completed, which would turn a truncated (or
	// retry-truncated) answer into a successful final one. Responses clients
	// (Codex) treat a missing terminal as transient and retry the turn.
	sawFinish bool

	// finishReason is the last non-empty chat finish_reason. "length" and
	// "content_filter" terminate the Responses stream as response.incomplete
	// (status "incomplete" + incomplete_details) instead of response.completed,
	// so clients can tell a cut-off answer (e.g. truncated tool-call arguments)
	// from a finished one.
	finishReason string
}

// NewChatStreamToResponsesStream wraps an OpenAI chat-completion SSE body.
func NewChatStreamToResponsesStream(source io.ReadCloser) *ChatStreamToResponsesStream {
	return NewChatStreamToResponsesStreamWithCustomTools(source, nil)
}

// NewChatStreamToResponsesStreamWithCustomTools is
// NewChatStreamToResponsesStream with the request's Responses custom
// (freeform) tool names, so calls for those tools come back as
// custom_tool_call items.
func NewChatStreamToResponsesStreamWithCustomTools(source io.ReadCloser, customTools map[string]bool) *ChatStreamToResponsesStream {
	return &ChatStreamToResponsesStream{
		streamSource:    newStreamSource(source),
		frames:          newSSEFrameReader(source, false),
		respID:          "resp_" + hexString(randomIDBytes(16)),
		msgID:           "msg_" + hexString(randomIDBytes(12)),
		started:         time.Now().Unix(),
		completed:       false,
		usage:           map[string]any{},
		msgIndex:        -1,
		reasoningIndex:  -1,
		reasoningItemID: "rs_" + hexString(randomIDBytes(12)),
		refusalIndex:    -1,
		refusalItemID:   "msg_" + hexString(randomIDBytes(12)),
		toolCallByIndex: map[int]*streamedToolCall{},
		customTools:     customTools,
	}
}

func hexString(buf []byte) string {
	const digits = "0123456789abcdef"
	out := make([]byte, 0, len(buf)*2)
	for _, b := range buf {
		out = append(out, digits[b>>4], digits[b&0x0f])
	}
	return string(out)
}

func (s *ChatStreamToResponsesStream) Read(p []byte) (int, error) {
	for s.pending.Len() == 0 && !s.completed {
		if err := s.pullEvent(); err != nil {
			if err == io.EOF {
				s.finish()
			} else {
				return 0, err
			}
		}
	}
	if s.pending.Len() > 0 {
		n, _ := s.pending.Read(p)
		return n, nil
	}
	return 0, io.EOF
}

// pullEvent reads one SSE frame from the chat stream.
func (s *ChatStreamToResponsesStream) pullEvent() error {
	_, data, err := s.frames.next()
	if err != nil {
		return err
	}
	s.handleFrame(data)
	return nil
}

type chatStreamToolCall struct {
	Index    *int   `json:"index"`
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function *struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

func (s *ChatStreamToResponsesStream) handleFrame(data string) {
	data = strings.TrimSpace(data)
	if data == "" {
		return
	}
	if data == "[DONE]" {
		s.sawFinish = true
		return
	}
	var frame struct {
		ID      string `json:"id"`
		Model   string `json:"model"`
		Choices []struct {
			Delta struct {
				Role             *string              `json:"role"`
				Content          any                  `json:"content"`
				ReasoningContent string               `json:"reasoning_content"`
				Reasoning        string               `json:"reasoning"`
				Refusal          string               `json:"refusal"`
				ToolCalls        []chatStreamToolCall `json:"tool_calls"`
			} `json:"delta"`
			FinishReason *string `json:"finish_reason"`
		} `json:"choices"`
		Usage json.RawMessage `json:"usage"`
		Error json.RawMessage `json:"error"`
	}
	if err := json.Unmarshal([]byte(data), &frame); err != nil {
		return
	}
	if s.model == "" && frame.Model != "" {
		s.model = frame.Model
	}
	if len(frame.Usage) > 0 && string(frame.Usage) != "null" && string(frame.Usage) != "{}" {
		var raw map[string]any
		if err := json.Unmarshal(frame.Usage, &raw); err == nil {
			if converted := chatUsageToResponsesUsage(raw); converted != nil {
				s.usage = converted
			}
		}
	}
	if len(frame.Error) > 0 && string(frame.Error) != "null" {
		var errObj struct {
			Message string `json:"message"`
			Type    string `json:"type"`
			Code    string `json:"code"`
		}
		_ = json.Unmarshal(frame.Error, &errObj)
		if errObj.Message == "" {
			errObj.Message = "upstream stream error"
		}
		if errObj.Type == "" {
			errObj.Type = "stream_error"
		}
		s.pending.WriteString("event: response.failed\n")
		s.writeData(map[string]any{"type": "response.failed", "response": map[string]any{
			"id": s.respID, "object": "response", "status": "failed", "model": s.model,
			"error": map[string]any{"code": errObj.Code, "message": errObj.Message, "type": errObj.Type},
		}})
		s.completed = true
		return
	}
	for _, choice := range frame.Choices {
		delta := choice.Delta
		reasoning := delta.ReasoningContent
		if reasoning == "" {
			reasoning = delta.Reasoning
		}
		if reasoning != "" {
			s.appendReasoning(reasoning)
		}
		for _, call := range delta.ToolCalls {
			s.appendToolCall(call)
		}
		if delta.Refusal != "" {
			s.appendRefusal(delta.Refusal)
		}
		var text string
		switch value := delta.Content.(type) {
		case string:
			text = value
		case nil:
			// finish_reason-only frames carry no content.
		default:
			if raw, err := json.Marshal(value); err == nil {
				var parts []inputPart
				if json.Unmarshal(raw, &parts) == nil {
					for _, part := range parts {
						if part.Type == "text" {
							text += part.Text
						}
					}
				}
			}
		}
		if text != "" {
			s.announceMessage()
			s.outputText.WriteString(text)
			s.pending.WriteString("event: response.output_text.delta\n")
			s.writeData(map[string]any{
				"type": "response.output_text.delta", "sequence_number": s.nextSeq(),
				"item_id": s.msgID, "output_index": s.msgIndex, "content_index": 0,
				"delta": text,
			})
		}
		if choice.FinishReason != nil {
			s.sawFinish = true
			if reason := strings.TrimSpace(*choice.FinishReason); reason != "" {
				s.finishReason = reason
			}
			s.preamble()
		}
	}
}

// appendReasoning streams one reasoning delta as the Responses reasoning item
// with a single summary part. The item is announced on first use so the
// reasoning summary appears ahead of the answer text it leads up to.
func (s *ChatStreamToResponsesStream) appendReasoning(delta string) {
	if !s.reasoningAnnounced {
		s.reasoningAnnounced = true
		s.reasoningIndex = s.allocOutputIndex()
		s.preamble()
		s.pending.WriteString("event: response.output_item.added\n")
		s.writeData(map[string]any{
			"type": "response.output_item.added", "sequence_number": s.nextSeq(),
			"output_index": s.reasoningIndex,
			"item": map[string]any{
				"id": s.reasoningItemID, "type": "reasoning", "summary": []any{},
			},
		})
		s.pending.WriteString("event: response.reasoning_summary_part.added\n")
		s.writeData(map[string]any{
			"type": "response.reasoning_summary_part.added", "sequence_number": s.nextSeq(),
			"item_id": s.reasoningItemID, "output_index": s.reasoningIndex, "summary_index": 0,
			"part": map[string]any{"type": "summary_text", "text": ""},
		})
	}
	s.reasoningText.WriteString(delta)
	s.pending.WriteString("event: response.reasoning_summary_text.delta\n")
	s.writeData(map[string]any{
		"type": "response.reasoning_summary_text.delta", "sequence_number": s.nextSeq(),
		"item_id": s.reasoningItemID, "output_index": s.reasoningIndex, "summary_index": 0,
		"delta": delta,
	})
}

func (s *ChatStreamToResponsesStream) reasoningItem(text string) map[string]any {
	return map[string]any{
		"id": s.reasoningItemID, "type": "reasoning",
		"summary": []any{map[string]any{"type": "summary_text", "text": text}},
	}
}

// appendToolCall folds one chat tool-call delta into its assembled item,
// announcing the item on first sight and streaming argument fragments as they
// arrive (upstreams split a call across many frames).
func (s *ChatStreamToResponsesStream) appendToolCall(call chatStreamToolCall) {
	index := 0
	if call.Index != nil {
		index = *call.Index
	}
	tc := s.toolCallByIndex[index]
	if tc != nil && toolCallDeltaStartsAnotherCall(tc.callID, tc.callIDFromUpstream, tc.args.Len() > 0, tc.name, call) {
		tc = nil
	}
	if tc == nil {
		tc = &streamedToolCall{}
		s.toolCallByIndex[index] = tc
		s.toolCalls = append(s.toolCalls, tc)
	}
	if call.ID != "" {
		tc.callID = call.ID
		tc.callIDFromUpstream = true
	}
	if call.Function != nil && call.Function.Name != "" {
		tc.name = call.Function.Name
	}
	if tc.callID == "" {
		tc.callID = "call_" + hexString(randomIDBytes(12))
	}
	// When the request declared custom (freeform) tools, wait for the tool
	// name before announcing the item: only then do we know whether this call
	// is a custom_tool_call or a function_call.
	if !tc.announced && (tc.name != "" || len(s.customTools) == 0) {
		s.announceToolCall(tc)
	}
	if call.Function == nil || call.Function.Arguments == "" {
		return
	}
	tc.args.WriteString(call.Function.Arguments)
	if !tc.announced || tc.custom {
		return
	}
	s.emitToolArgumentsDelta(tc, call.Function.Arguments)
}

// announceToolCall emits response.output_item.added for a tool call. Custom
// tools become custom_tool_call items; everything else is a function_call.
func (s *ChatStreamToResponsesStream) announceToolCall(tc *streamedToolCall) {
	if tc.announced {
		return
	}
	tc.announced = true
	tc.custom = s.customTools != nil && s.customTools[strings.TrimSpace(tc.name)]
	prefix := "fc_"
	if tc.custom {
		prefix = "ctc_"
	}
	tc.itemID = prefix + hexString(randomIDBytes(12))
	tc.outputIndex = s.allocOutputIndex()
	s.preamble()
	s.pending.WriteString("event: response.output_item.added\n")
	itemType := "function_call"
	if tc.custom {
		itemType = "custom_tool_call"
	}
	item := map[string]any{
		"id": tc.itemID, "type": itemType, "status": "in_progress",
		"call_id": tc.callID, "name": tc.name,
	}
	if tc.custom {
		item["input"] = ""
	} else {
		item["arguments"] = ""
	}
	s.writeData(map[string]any{
		"type": "response.output_item.added", "sequence_number": s.nextSeq(),
		"output_index": tc.outputIndex,
		"item":         item,
	})
	if !tc.custom && tc.args.Len() > tc.sentArgs {
		// Arguments arrived before the name did; stream them now.
		s.emitToolArgumentsDelta(tc, tc.args.String()[tc.sentArgs:])
	}
}

func (s *ChatStreamToResponsesStream) emitToolArgumentsDelta(tc *streamedToolCall, delta string) {
	if delta == "" {
		return
	}
	tc.sentArgs += len(delta)
	s.pending.WriteString("event: response.function_call_arguments.delta\n")
	s.writeData(map[string]any{
		"type": "response.function_call_arguments.delta", "sequence_number": s.nextSeq(),
		"item_id": tc.itemID, "output_index": tc.outputIndex,
		"delta": delta,
	})
}

func (s *ChatStreamToResponsesStream) customToolCallItem(tc *streamedToolCall, input, status string) map[string]any {
	return map[string]any{
		"id": tc.itemID, "type": "custom_tool_call", "status": status,
		"call_id": tc.callID, "name": tc.name, "input": input,
	}
}

func (s *ChatStreamToResponsesStream) allocOutputIndex() int {
	index := s.nextOutputIndex
	s.nextOutputIndex++
	return index
}

// preamble emits response.created / response.in_progress once per response.
func (s *ChatStreamToResponsesStream) preamble() {
	if s.preambleSent {
		return
	}
	s.preambleSent = true
	s.pending.WriteString("event: response.created\n")
	s.writeData(map[string]any{
		"type": "response.created", "sequence_number": s.nextSeq(),
		"response": map[string]any{
			"id": s.respID, "object": "response", "created_at": s.started,
			"status": "in_progress", "model": s.model, "output": []any{},
		},
	})
	s.pending.WriteString("event: response.in_progress\n")
	s.writeData(map[string]any{
		"type": "response.in_progress", "sequence_number": s.nextSeq(),
		"response": map[string]any{
			"id": s.respID, "object": "response", "created_at": s.started,
			"status": "in_progress", "model": s.model, "output": []any{},
		},
	})
}

// announceMessage emits the assistant message item the text deltas belong to.
// It is allocated lazily so a tool-call-only answer does not grow a phantom
// empty message (the client would render an empty bubble for it).
func (s *ChatStreamToResponsesStream) announceMessage() {
	if s.msgAnnounced {
		return
	}
	s.msgAnnounced = true
	s.msgIndex = s.allocOutputIndex()
	s.preamble()
	s.pending.WriteString("event: response.output_item.added\n")
	s.writeData(map[string]any{
		"type": "response.output_item.added", "sequence_number": s.nextSeq(),
		"output_index": s.msgIndex,
		"item": map[string]any{
			"id": s.msgID, "type": "message", "status": "in_progress",
			"role": "assistant", "content": []any{},
		},
	})
	s.pending.WriteString("event: response.content_part.added\n")
	s.writeData(map[string]any{
		"type": "response.content_part.added", "sequence_number": s.nextSeq(),
		"item_id": s.msgID, "output_index": s.msgIndex, "content_index": 0,
		"part": map[string]any{"type": "output_text", "text": "", "annotations": []any{}},
	})
}

// appendRefusal streams one delta.refusal chunk as a Responses refusal message
// item. The item is allocated lazily (a refusal-only turn must not grow a
// phantom empty output_text message) and announced with a refusal content part
// before the first delta, matching OpenAI's response.refusal.* event shape.
func (s *ChatStreamToResponsesStream) appendRefusal(delta string) {
	if !s.refusalAnnounced {
		s.refusalAnnounced = true
		s.refusalIndex = s.allocOutputIndex()
		s.preamble()
		s.pending.WriteString("event: response.output_item.added\n")
		s.writeData(map[string]any{
			"type": "response.output_item.added", "sequence_number": s.nextSeq(),
			"output_index": s.refusalIndex,
			"item": map[string]any{
				"id": s.refusalItemID, "type": "message", "status": "in_progress",
				"role": "assistant", "content": []any{},
			},
		})
		s.pending.WriteString("event: response.content_part.added\n")
		s.writeData(map[string]any{
			"type": "response.content_part.added", "sequence_number": s.nextSeq(),
			"item_id": s.refusalItemID, "output_index": s.refusalIndex, "content_index": 0,
			"part": map[string]any{"type": "refusal", "refusal": ""},
		})
	}
	s.refusalText.WriteString(delta)
	s.pending.WriteString("event: response.refusal.delta\n")
	s.writeData(map[string]any{
		"type": "response.refusal.delta", "sequence_number": s.nextSeq(),
		"item_id": s.refusalItemID, "output_index": s.refusalIndex, "content_index": 0,
		"delta": delta,
	})
}

// refusalMessageItem is the terminal message item carrying the full refusal
// text as a refusal content part.
func (s *ChatStreamToResponsesStream) refusalMessageItem(refusal, status string) map[string]any {
	return map[string]any{
		"id": s.refusalItemID, "type": "message", "status": status,
		"role":    "assistant",
		"content": []any{map[string]any{"type": "refusal", "refusal": refusal}},
	}
}

func (s *ChatStreamToResponsesStream) nextSeq() int {
	s.seq++
	return s.seq
}

// finish emits the terminal events after the last delta: the done events for
// every output item, followed by response.completed carrying the assembled
// output array and usage.
func (s *ChatStreamToResponsesStream) finish() {
	if s.finished {
		return
	}
	s.finished = true
	s.preamble()
	if !s.sawFinish {
		// The chat stream ended without a finish_reason or [DONE]. Never
		// fabricate response.completed here: that would hand the client a
		// successful looking (possibly empty or cut-off) final answer. Report
		// a retryable failure instead — the Responses stream must terminate
		// with response.failed when the upstream did not finish.
		s.failStream("upstream stream ended before completion")
		return
	}
	for _, tc := range s.toolCalls {
		if !tc.announced {
			s.announceToolCall(tc)
		}
	}
	if !s.msgAnnounced && len(s.toolCalls) == 0 && !s.reasoningAnnounced && !s.refusalAnnounced {
		// Nothing streamed at all: still emit the message shape so the
		// document carries an output item (ChatToResponses does the same).
		s.announceMessage()
	}
	outText := s.outputText.String()
	status, incompleteReason := responsesFinishStatus(s.finishReason)
	// Output items share the response's terminal status (OpenAI marks the
	// items of an incomplete response "incomplete" too).
	itemStatus := status

	type outputItem struct {
		index int
		item  map[string]any
	}
	items := make([]outputItem, 0, len(s.toolCalls)+2)
	if s.reasoningAnnounced {
		reasoning := s.reasoningText.String()
		s.pending.WriteString("event: response.reasoning_summary_text.done\n")
		s.writeData(map[string]any{
			"type": "response.reasoning_summary_text.done", "sequence_number": s.nextSeq(),
			"item_id": s.reasoningItemID, "output_index": s.reasoningIndex, "summary_index": 0,
			"text": reasoning,
		})
		s.pending.WriteString("event: response.reasoning_summary_part.done\n")
		s.writeData(map[string]any{
			"type": "response.reasoning_summary_part.done", "sequence_number": s.nextSeq(),
			"item_id": s.reasoningItemID, "output_index": s.reasoningIndex, "summary_index": 0,
			"part": map[string]any{"type": "summary_text", "text": reasoning},
		})
		items = append(items, outputItem{index: s.reasoningIndex, item: s.reasoningItem(reasoning)})
	}
	if s.msgAnnounced {
		s.pending.WriteString("event: response.output_text.done\n")
		s.writeData(map[string]any{
			"type": "response.output_text.done", "sequence_number": s.nextSeq(),
			"item_id": s.msgID, "output_index": s.msgIndex, "content_index": 0, "text": outText,
		})
		s.pending.WriteString("event: response.content_part.done\n")
		s.writeData(map[string]any{
			"type": "response.content_part.done", "sequence_number": s.nextSeq(),
			"item_id": s.msgID, "output_index": s.msgIndex, "content_index": 0,
			"part": map[string]any{"type": "output_text", "text": outText, "annotations": []any{}},
		})
		items = append(items, outputItem{index: s.msgIndex, item: s.messageItem(outText, itemStatus)})
	}
	if s.refusalAnnounced {
		refusal := s.refusalText.String()
		s.pending.WriteString("event: response.refusal.done\n")
		s.writeData(map[string]any{
			"type": "response.refusal.done", "sequence_number": s.nextSeq(),
			"item_id": s.refusalItemID, "output_index": s.refusalIndex, "content_index": 0,
			"refusal": refusal,
		})
		s.pending.WriteString("event: response.content_part.done\n")
		s.writeData(map[string]any{
			"type": "response.content_part.done", "sequence_number": s.nextSeq(),
			"item_id": s.refusalItemID, "output_index": s.refusalIndex, "content_index": 0,
			"part": map[string]any{"type": "refusal", "refusal": refusal},
		})
		items = append(items, outputItem{index: s.refusalIndex, item: s.refusalMessageItem(refusal, itemStatus)})
	}
	for _, tc := range s.toolCalls {
		if tc.custom {
			input := customToolInput(tc.args.String())
			if input != "" {
				s.pending.WriteString("event: response.custom_tool_call_input.delta\n")
				s.writeData(map[string]any{
					"type": "response.custom_tool_call_input.delta", "sequence_number": s.nextSeq(),
					"item_id": tc.itemID, "output_index": tc.outputIndex, "delta": input,
				})
			}
			s.pending.WriteString("event: response.custom_tool_call_input.done\n")
			s.writeData(map[string]any{
				"type": "response.custom_tool_call_input.done", "sequence_number": s.nextSeq(),
				"item_id": tc.itemID, "output_index": tc.outputIndex, "input": input,
			})
			items = append(items, outputItem{index: tc.outputIndex, item: s.customToolCallItem(tc, input, itemStatus)})
			continue
		}
		arguments := tc.args.String()
		s.pending.WriteString("event: response.function_call_arguments.done\n")
		s.writeData(map[string]any{
			"type": "response.function_call_arguments.done", "sequence_number": s.nextSeq(),
			"item_id": tc.itemID, "output_index": tc.outputIndex, "arguments": arguments,
		})
		items = append(items, outputItem{index: tc.outputIndex, item: s.functionCallItem(tc, arguments, itemStatus)})
	}
	sort.SliceStable(items, func(i, j int) bool { return items[i].index < items[j].index })
	output := make([]any, 0, len(items))
	for _, entry := range items {
		s.pending.WriteString("event: response.output_item.done\n")
		s.writeData(map[string]any{
			"type": "response.output_item.done", "sequence_number": s.nextSeq(),
			"output_index": entry.index, "item": entry.item,
		})
		output = append(output, entry.item)
	}

	// s.usage is already in the Responses shape (chatUsageToResponsesUsage).
	usage := s.usage
	if len(usage) == 0 {
		usage = map[string]any{
			"input_tokens":  0,
			"output_tokens": 0,
			"total_tokens":  0,
		}
	}
	eventType := "response.completed"
	response := map[string]any{
		"id": s.respID, "object": "response", "created_at": s.started,
		"status": status, "model": s.model,
		"output": output,
		"usage":  usage,
	}
	if incompleteReason != "" {
		eventType = "response.incomplete"
		response["incomplete_details"] = map[string]any{"reason": incompleteReason}
	}
	s.pending.WriteString("event: " + eventType + "\n")
	s.writeData(map[string]any{
		"type": eventType, "sequence_number": s.nextSeq(),
		"response": response,
	})
	s.completed = true
}

// failStream terminates the Responses stream with response.failed. The error
// code is deliberately generic/unknown to Responses clients' terminal-error
// classifiers so they treat it as retryable (Codex, for one, retries a turn
// that failed with an unrecognised stream error).
func (s *ChatStreamToResponsesStream) failStream(message string) {
	s.pending.WriteString("event: response.failed\n")
	s.writeData(map[string]any{
		"type": "response.failed", "sequence_number": s.nextSeq(),
		"response": map[string]any{
			"id": s.respID, "object": "response", "created_at": s.started,
			"status": "failed", "model": s.model,
			"error": map[string]any{
				"code": "stream_disconnected", "message": message, "type": "server_error",
			},
		},
	})
	s.completed = true
}

func (s *ChatStreamToResponsesStream) messageItem(text, status string) map[string]any {
	return map[string]any{
		"id": s.msgID, "type": "message", "status": status,
		"role": "assistant",
		"content": []any{map[string]any{
			"type": "output_text", "text": text, "annotations": []any{},
		}},
	}
}

func (s *ChatStreamToResponsesStream) functionCallItem(tc *streamedToolCall, arguments, status string) map[string]any {
	return map[string]any{
		"id": tc.itemID, "type": "function_call", "status": status,
		"call_id": tc.callID, "name": tc.name, "arguments": arguments,
	}
}

func (s *ChatStreamToResponsesStream) writeData(payload map[string]any) {
	encoded, err := json.Marshal(payload)
	if err != nil {
		return
	}
	s.pending.WriteString("data: ")
	s.pending.Write(encoded)
	s.pending.WriteString("\n\n")
}
