package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/lan/meta-gateway/internal/relay"
	"github.com/lan/meta-gateway/internal/routing"
)

// maxModelFallbackDepth caps how many model-level fallbacks a single request may
// take (route A -> B -> C). The chain normally stops at the first route that has
// no fallback_models of its own.
const maxModelFallbackDepth = 3

// parseFallbackModels decodes route.fallback_models, a JSON array of model names
// tried in order after every attempt on the route's own model failed. Empty or
// malformed values mean "no fallback".
func parseFallbackModels(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	var models []string
	if err := json.Unmarshal([]byte(raw), &models); err != nil {
		return nil
	}
	out := make([]string, 0, len(models))
	seen := make(map[string]bool, len(models))
	for _, m := range models {
		m = strings.TrimSpace(m)
		if m == "" || seen[m] {
			continue
		}
		seen[m] = true
		out = append(out, m)
	}
	return out
}

// allowsFallbackModel re-applies the downstream key's model allow/deny lists to
// a fallback model. The HTTP layer validates only the model the client asked
// for, so without this a route fallback could hand a restricted key a model it
// is not allowed to use. An empty allowlist means "no allowlist"; a denylist
// entry always wins.
//
// Matching is deliberately exact, mirroring auth.ModelFilter.Allows: any extra
// leniency here would make a fallback replay less restricted than the direct
// request it replaces.
func (r *Request) allowsFallbackModel(model string) bool {
	model = strings.TrimSpace(model)
	if model == "" {
		return false
	}
	for _, deny := range r.DeniedModels {
		if strings.TrimSpace(deny) == model {
			return false
		}
	}
	if len(r.AllowedModels) == 0 {
		return true
	}
	for _, allow := range r.AllowedModels {
		if strings.TrimSpace(allow) == model {
			return true
		}
	}
	return false
}

// tryModelFallbacks walks route.fallback_models after every attempt on the
// requested model has failed or no channel was eligible: the same request is
// replayed against the next fallback model, body "model" field included.
//
// The idea mirrors LiteLLM/Bifrost fallbacks: the chain is per route and the
// fallback model must still be allowed for the key (TeamAccess.AllowsModel), so
// a restricted key is never widened by a fallback. Only retry-safe requests
// qualify, and a fallback re-entry never starts a chain of its own
// (InModelFallback) — this outer loop walks the whole list.
func (s *Service) tryModelFallbacks(ctx context.Context, req *Request, lastMeta *AttemptMeta) (*relay.Result, *AttemptMeta, bool) {
	if req.InModelFallback || req.Probe || req.Diagnostic || pinnedUpstream(*req) {
		return nil, nil, false
	}
	if req.FallbackDepth >= maxModelFallbackDepth || !retrySafeRequest(*req) {
		return nil, nil, false
	}
	if req.TeamAccess != nil && req.TeamAccess.DisableFailover {
		return nil, nil, false
	}
	route, err := s.db.Route.GetByModel(req.Model)
	if err != nil || route == nil {
		return nil, nil, false
	}
	chain := parseFallbackModels(route.FallbackModels)
	if len(chain) == 0 {
		return nil, nil, false
	}
	tried := map[string]bool{req.Model: true}
	for _, m := range req.FallbackTried {
		tried[m] = true
	}
	var fbRes *relay.Result
	var fbMeta *AttemptMeta
	for _, model := range chain {
		if ctx.Err() != nil {
			return nil, nil, false
		}
		if tried[model] {
			continue
		}
		if req.TeamAccess != nil && !req.TeamAccess.AllowsModel(model) {
			continue
		}
		if !req.allowsFallbackModel(model) {
			// The HTTP layer only validates the model the client asked for; a
			// fallback picks its model here, so the key's allow/deny lists have
			// to be re-applied or a restricted key would be widened.
			continue
		}
		body, ok := rewriteFallbackBody(req, model)
		if !ok {
			continue
		}
		next := *req
		next.Model = model
		if next.RequestedModel == "" {
			next.RequestedModel = req.Model
		}
		// Keep the original model across a multi-hop chain so every attempt log
		// row of the replay says which model it stood in for.
		next.FallbackFrom = req.FallbackFrom
		if next.FallbackFrom == "" {
			next.FallbackFrom = req.Model
		}
		next.Body = body
		next.InModelFallback = true
		next.FallbackDepth = req.FallbackDepth + 1
		next.FallbackTried = append(append([]string(nil), req.FallbackTried...), req.Model)
		next.RouteID = 0
		next.MemberID = 0
		next.UpstreamModel = ""
		next.UpstreamURLActual = ""
		next.GrayAttempt = false
		next.KeyRetries = 0
		res, meta := s.ForwardWithMeta(ctx, next)
		if res != nil && res.Err != nil && errors.Is(res.Err, routing.ErrNoEligible) {
			// The fallback model has no eligible channel for this key/group:
			// skip it and keep looking down the chain.
			continue
		}
		if !modelFallbackFailed(res) {
			if meta != nil {
				meta.FallbackFrom = req.Model
			}
			return res, meta, true
		}
		if fbRes != nil && fbRes.Body != nil {
			_ = fbRes.Body.Close()
		}
		fbRes, fbMeta = res, meta
	}
	if fbRes != nil {
		return fbRes, fbMeta, true
	}
	return nil, nil, false
}

// modelFallbackFailed reports whether a fallback attempt failed in a way that
// should keep walking the chain. Plain client-input errors (400/413/422) are
// returned as-is instead of trying yet another model.
func modelFallbackFailed(res *relay.Result) bool {
	if res == nil || res.Err != nil {
		return true
	}
	switch res.StatusCode {
	case http.StatusBadRequest, http.StatusRequestEntityTooLarge, http.StatusUnprocessableEntity:
		return false
	}
	return res.StatusCode >= 400
}

// rewriteFallbackBody rewrites the request body's "model" field from the model
// being tried to the fallback model. Reports false when the body carries no
// model field (or cannot be rewritten), which skips that fallback.
func rewriteFallbackBody(req *Request, model string) ([]byte, bool) {
	if len(req.Body) == 0 {
		return nil, false
	}
	if strings.HasPrefix(strings.ToLower(req.ContentType), "multipart/form-data") {
		body := rewriteMultipartModel(req.Body, req.Model, model, req.ContentType)
		if bytes.Equal(body, req.Body) {
			return nil, false
		}
		return body, true
	}
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(req.Body, &payload); err != nil {
		return nil, false
	}
	if _, ok := payload["model"]; !ok {
		return nil, false
	}
	raw, err := json.Marshal(model)
	if err != nil {
		return nil, false
	}
	payload["model"] = raw
	out, err := json.Marshal(payload)
	if err != nil {
		return nil, false
	}
	return out, true
}
