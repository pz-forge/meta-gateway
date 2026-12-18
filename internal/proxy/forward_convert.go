package proxy

import (
	"bytes"
	"fmt"
	"io"
	"net/http"

	"github.com/lan/meta-gateway/internal/adapters"
	"github.com/lan/meta-gateway/internal/dsml"
	"github.com/lan/meta-gateway/internal/relay"
	"github.com/lan/meta-gateway/internal/usage"
)

// forward_convert.go turns an upstream 2xx body into the contract the client
// asked for. It was the second ~130-line block of ForwardWithMeta's key loop and
// is a pure function of the attempt's plan plus the response: stream policy
// folding/expanding, the N×M translation pair's Response/Stream modes, the
// composed adapter's WrapStream, the channel's response mapping, and the
// empty-success check that turns a 2xx non-answer into a failover.

// convertInput is the plan slice this conversion needs. Passed as a struct so
// the call site reads as a list of facts rather than seven positional booleans.
type convertInput struct {
	adapter                 adapters.ForwardAdapter
	channelMap              UpstreamMap
	translation             *adapters.Translation
	effectivePath           string
	aggregateUpstreamStream bool
	synthesizeClientStream  bool
	// clientStream is the DOWNSTREAM choice, which decides the response shape:
	// the stream policy above may have made the upstream speak differently.
	clientStream bool
	// customTools holds the Responses "custom" (freeform) tool names of the
	// request when the client speaks Responses and the response travelled
	// through the chat pivot; the translator uses it to restore
	// custom_tool_call items.
	customTools map[string]bool
	// onDuplicateReasoning, when set, is invoked at most once if a streaming
	// chat completion is cut short by the duplicate-reasoning guard. The call
	// site uses it to log the anomaly and cool the faulty member.
	onDuplicateReasoning func()
}

// convertSuccessBody rewrites the result of a 2xx attempt in place. Anything that
// is not a successful response with a body is returned untouched.
func convertSuccessBody(result *relay.Result, in convertInput) *relay.Result {
	if result == nil || result.Err != nil || result.StatusCode < 200 || result.StatusCode >= 300 || result.Body == nil {
		return result
	}
	// Meter upstream bytes before reshaping: cache counts have protocol-specific
	// semantics and response maps may omit usage entirely. Preserve that evidence
	// independently of the downstream document.
	upstreamStream := (in.clientStream || in.aggregateUpstreamStream) && !in.synthesizeClientStream
	meter := usage.NewTee(result.Body, upstreamStream)
	result.Body = meter
	result.MeteredUsage = func() usage.Tokens {
		_ = meter.Close()
		return meter.Tokens()
	}
	// Stream policy: fold a forced upstream stream into one completion, or expand
	// a forced non-stream answer into a single-chunk SSE replay — both before the
	// protocol translation below, which then sees the shape it expects.
	if in.aggregateUpstreamStream {
		aggregated, aggErr := aggregateChatStream(result.Body)
		_ = result.Body.Close()
		if aggErr != nil {
			result = &relay.Result{StatusCode: result.StatusCode, Header: result.Header, LatencyMs: result.LatencyMs, Err: fmt.Errorf("stream aggregation failed: %w", aggErr)}
		} else {
			if in.effectivePath == "chat/completions" {
				aggregated, _ = dsml.RepairCompletion(aggregated)
			}
			if in.effectivePath == "chat/completions" && isDuplicateReasoningCompletion(aggregated) {
				result = &relay.Result{StatusCode: result.StatusCode, Header: result.Header, LatencyMs: result.LatencyMs, Err: ErrDuplicateReasoning}
			} else {
				result.Body = io.NopCloser(bytes.NewReader(aggregated))
				if result.Header == nil {
					result.Header = make(http.Header)
				}
				result.Header.Set("Content-Type", "application/json")
			}
		}
	} else if in.synthesizeClientStream {
		raw, readErr := readResponseBody(result.Body, preserveBodyReadLimit)
		_ = result.Body.Close()
		var synthesized []byte
		duplicate := false
		if readErr == nil {
			if in.effectivePath == "chat/completions" {
				raw, _ = dsml.RepairCompletion(raw)
				duplicate = isDuplicateReasoningCompletion(raw)
			}
			if !duplicate {
				synthesized, readErr = synthesizeStreamFromCompletion(raw)
			}
		}
		if duplicate {
			result = &relay.Result{StatusCode: result.StatusCode, Header: result.Header, LatencyMs: result.LatencyMs, Err: ErrDuplicateReasoning}
		} else if readErr != nil {
			result = &relay.Result{StatusCode: result.StatusCode, Header: result.Header, LatencyMs: result.LatencyMs, Err: fmt.Errorf("stream synthesis failed: %w", readErr)}
		} else {
			result.Body = io.NopCloser(bytes.NewReader(synthesized))
			if result.Header == nil {
				result.Header = make(http.Header)
			}
			result.Header.Set("Content-Type", "text/event-stream")
		}
	}
	// N×M matrix path: the (anthropic → family) pair's Response/Stream modes
	// convert upstream output back to the Anthropic contract.
	//
	// A failed stream-policy conversion above replaced result with an error that
	// carries NO body, so the outer body check no longer holds here: every branch
	// below must re-verify it or it reads from a nil body and panics.
	convertible := result.Err == nil && result.Body != nil
	if convertible && in.translation != nil {
		if in.clientStream && in.translation.Stream != nil {
			result = wrapStreamBody(result, in.effectivePath, func() (io.ReadCloser, error) {
				body := result.Body
				if in.effectivePath == "chat/completions" {
					// The upstream is a chat SSE stream being translated for a
					// Responses/Messages client: run the same chat guards
					// (numeric error frames, DSML repair, duplicate-reasoning)
					// before the translator so those protections do not stop
					// at the native chat/completions path.
					guard := dsml.NewStreamGuard(normalizeStreamErrorFrames(body))
					body = newDuplicateReasoningGuard(guard, func() {
						result.StreamAnomaly = true
						if in.onDuplicateReasoning != nil {
							in.onDuplicateReasoning()
						}
					})
				}
				if len(in.customTools) > 0 && in.translation.StreamWithCustomTools != nil {
					return in.translation.StreamWithCustomTools(in.effectivePath, body, in.customTools)
				}
				return in.translation.Stream(in.effectivePath, body)
			})
		} else if !in.clientStream && in.translation.Response != nil {
			raw, failed := readBodyForConversion(result)
			if failed != nil {
				result = failed
			} else {
				if in.effectivePath == "chat/completions" {
					raw, _ = dsml.RepairCompletion(raw)
				}
				if in.effectivePath == "chat/completions" && isDuplicateReasoningCompletion(raw) {
					result = &relay.Result{StatusCode: result.StatusCode, Header: result.Header, LatencyMs: result.LatencyMs, Err: ErrDuplicateReasoning}
				} else {
					var converted []byte
					var convErr error
					if len(in.customTools) > 0 && in.translation.ResponseWithCustomTools != nil {
						converted, convErr = in.translation.ResponseWithCustomTools(in.effectivePath, raw, in.customTools)
					} else {
						converted, convErr = in.translation.Response(in.effectivePath, raw)
					}
					if convErr != nil {
						result = &relay.Result{
							StatusCode: adapterErrorStatus(convErr, http.StatusBadGateway),
							Header:     result.Header,
							LatencyMs:  result.LatencyMs,
							Err:        fmt.Errorf("proxy: anthropic response: %w", convErr),
						}
					} else {
						result = replaceBody(result, in.effectivePath, in.adapter.Name(), converted)
					}
				}
			}
		}
	} else if convertible && in.clientStream {
		// Reshape native/upstream SSE into the downstream contract (the composed
		// adapter pivots through OpenAI SSE internally), then stamp a numeric
		// status onto status-less error frames and guard chat SSE against a
		// malformed DSML tool call leaking through as plain text.
		result = wrapStreamBody(result, in.effectivePath, func() (io.ReadCloser, error) {
			wrapped, wrapErr := in.adapter.WrapStream(in.effectivePath, result.Body)
			if wrapErr != nil {
				return nil, wrapErr
			}
			if in.effectivePath == "chat/completions" {
				guard := dsml.NewStreamGuard(normalizeStreamErrorFrames(wrapped))
				return newDuplicateReasoningGuard(guard, func() {
					result.StreamAnomaly = true
					if in.onDuplicateReasoning != nil {
						in.onDuplicateReasoning()
					}
				}), nil
			}
			return wrapped, nil
		})
	} else if convertible {
		raw, failed := readBodyForConversion(result)
		if failed != nil {
			result = failed
		} else if converted, convErr := in.channelMap.ReshapeResponse(raw, in.effectivePath, in.adapter); convErr != nil {
			result = &relay.Result{
				StatusCode: adapterErrorStatus(convErr, http.StatusBadGateway),
				Header:     result.Header,
				LatencyMs:  result.LatencyMs,
				Err:        fmt.Errorf("proxy: %s response: %w", in.adapter.Name(), convErr),
			}
		} else {
			if in.effectivePath == "chat/completions" {
				converted, _ = dsml.RepairCompletion(converted)
			}
			if in.effectivePath == "chat/completions" && isDuplicateReasoningCompletion(converted) {
				// A completion whose final text is its own reasoning and carries
				// no tool call is a failed tool-call turn, not an answer: fail
				// over to another member instead of returning it as a success.
				result = &relay.Result{
					StatusCode: result.StatusCode,
					Header:     result.Header,
					LatencyMs:  result.LatencyMs,
					Err:        ErrDuplicateReasoning,
				}
			} else if in.effectivePath == "chat/completions" && isEmptyChatSuccess(converted) {
				// Empty-success check: a 2xx chat completion with no choices or an
				// empty message is a silent upstream failure — fail over instead of
				// returning emptiness. Runs after DSML repair so a response that was
				// only malformed markup (stripped to empty) is retried, not returned.
				result = &relay.Result{
					StatusCode: result.StatusCode,
					Header:     result.Header,
					LatencyMs:  result.LatencyMs,
					Err:        ErrEmptyCompletion,
				}
			} else {
				result = replaceBody(result, in.effectivePath, in.adapter.Name(), converted)
			}
		}
	}
	return result
}

// wrapStreamBody swaps in a reshaped stream and labels it as SSE — unless the
// path is binary, where the payload is not SSE at all. A wrap failure closes the
// upstream body: it is never handed to the client, so closing it is what returns
// the connection to the pool instead of leaking it.
func wrapStreamBody(result *relay.Result, path string, wrap func() (io.ReadCloser, error)) *relay.Result {
	wrapped, err := wrap()
	if err != nil {
		_ = result.Body.Close()
		return &relay.Result{Header: result.Header, LatencyMs: result.LatencyMs, Err: err}
	}
	result.Body = wrapped
	if result.Header == nil {
		result.Header = make(http.Header)
	}
	if !isBinaryResponsePath(path) {
		result.Header.Set("Content-Type", "text/event-stream")
	}
	return result
}

// readBodyForConversion drains and closes the upstream body so it can be
// rewritten. A read failure becomes a body-less error result carrying the
// upstream status; the bytes are nil in that case.
func readBodyForConversion(result *relay.Result) ([]byte, *relay.Result) {
	raw, err := readResponseBody(result.Body, preserveBodyReadLimit)
	_ = result.Body.Close()
	if err != nil {
		return nil, &relay.Result{StatusCode: result.StatusCode, Header: result.Header, LatencyMs: result.LatencyMs, Err: err}
	}
	return raw, nil
}

// replaceBody installs converted bytes and re-labels the response for the
// downstream contract.
func replaceBody(result *relay.Result, path, adapterName string, converted []byte) *relay.Result {
	result.Body = io.NopCloser(bytes.NewReader(converted))
	if result.Header == nil {
		result.Header = make(http.Header)
	}
	result.Header.Set("Content-Type", transformedContentType(path, adapterName, result.Header.Get("Content-Type")))
	return result
}
