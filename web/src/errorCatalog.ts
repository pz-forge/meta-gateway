/**
 * Unified error taxonomy.
 *
 * The backend surfaces dozens of raw category strings (from six service layers)
 * that historically rendered as inconsistent one-liners. This catalog maps
 * every known category to one of a small set of operator-facing error classes,
 * each with a stable title, a root-cause explanation, and a suggested fix.
 */

export type ErrorClass =
  | "network"
  | "auth"
  | "config"
  | "upstream_shape"
  | "missing_key"
  | "missing_user_token"
  | "rate_limited"
  | "upstream_reject"
  | "account_error"
  | "pinned_upstream"
  | "not_found"
  | "server"
  | "cancelled"
  | "empty_response"
  | "unknown";

export interface CategorizedError {
  /** Stable, translatable class used to pick title / hint templates. */
  class: ErrorClass;
  /** Raw backend category (or HTTP status) that produced this class. */
  raw: string;
  /** HTTP status when known (0 otherwise). */
  status?: number;
}

/** Map every known backend category string to its error class. */
const CATEGORY_TO_CLASS: Record<string, ErrorClass> = {
  // — Reachability / transport —
  transport: "network",
  upstream_failure: "network",
  connection_failed: "network",
  unreachable: "network",
  timeout: "network",
  dns_failure: "network",
  tls_failure: "network",
  outbound_blocked: "network",
  // The gateway gave up waiting for a request body (408, type
  // body_read_timeout). That is time, not size: the relay used to answer every
  // body-read failure as 413 body_too_large, which sent operators to
  // RELAY_MAX_BODY_MB — a knob that cannot help a slow or interrupted upload.
  // Classed as network because the cause is the upload path, not the channel.
  body_read_timeout: "network",
  // Upstream answered 200 on a streaming request but sent a protocol error
  // frame after text had already reached the client. Recorded as a failed
  // delivery with this brief so logs and channel diagnostics can classify it.
  stream_error_frame: "network",
  // Upstream 200 stream reached its terminal event ([DONE]/finish_reason) yet
  // the attempt still carried an error afterwards (e.g. a post-stream adapter
  // step failed). Before this key those rows were "200 / failed" with an empty
  // brief and never showed up in TopFailBriefs or diagnostics.
  stream_delivery_error: "network",

  // — Authentication / authorization —
  unauthorized: "auth",
  upstream_unauthorized: "auth",
  invalid_token: "auth",
  auth_failed: "auth",
  upstream_status_401: "auth",
  upstream_status_403: "auth",
  // Upstream account itself is out of quota/balance (insufficient_quota,
  // 预扣费额度失败, link_required, …): the whole channel is cooled down for a
  // long window, so the operator needs to top up / relink rather than retry.
  account_error: "account_error",
  user_token_not_for_models: "auth",
  session_expired: "auth",

  // — Configuration / invalid input —
  invalid_base_url: "config",
  invalid_url: "config",
  site_unavailable: "config",
  channel_disabled: "config",
  credential_unavailable: "config",
  credential_disabled: "config",
  unsupported_adapter: "config",
  invalid_metadata: "config",
  validation_error: "config",
  invalid_channel_id: "config",
  invalid_id: "config",
  identity_conflict: "config",
  unsupported_format: "config",
  config_incomplete: "config",
  // A request body over the gateway's own ceiling (413, type body_too_large).
  // The fix is operator configuration — RELAY_MAX_BODY_MB / RELAY_MAX_IMAGE_MB —
  // which is why it belongs with the other "your settings decide this" classes
  // rather than with the upstream's rejections.
  body_too_large: "config",

  // — Request conversion failed on our side (still the operator's config) —
  // These four come from `proxy_classify.go`'s `adapterErrorCategory`, which
  // runs when an adapter cannot turn the client request into an upstream one.
  // The proxy returns them directly and never retries another channel
  // ("request conversion is local validation, not an upstream health signal"),
  // so they must NOT read as a network fault: the fix is the channel's type,
  // endpoint mapping or payload rules, not its reachability.
  //
  // `unsupported_path` / `unsupported_feature` are raised by the adapters
  // themselves (an Anthropic or Gemini channel asked for a path or a feature it
  // cannot express); both answer 501. `adapter_request` is the catch-all for
  // every other translation failure and answers 400.
  unsupported_path: "config",
  unsupported_feature: "config",
  adapter_request: "config",

  // — The upstream answered, but not in a shape we can read —
  // `invalid_payload` is an adapter-level verdict on a 2xx body (the model
  // list, an account probe). It used to sit in "config", so a perfectly
  // configured channel whose upstream simply does not speak OpenAI was told
  // to "check Base URL, connection type and credentials" — sending the
  // operator off to re-type a URL that was already right. The body shape is
  // the upstream's, so it gets its own class.
  invalid_payload: "upstream_shape",

  // — Missing / masked API key —
  no_credential: "missing_key",
  missing_api_key: "missing_key",
  keys_masked: "missing_key",
  key_masked: "missing_key",
  skipped_masked: "missing_key",
  empty_token_list: "missing_key",
  token_created_but_secret_masked: "missing_key",
  already_has_api_key: "missing_key",

  // — Missing user (access) token —
  user_credential_unavailable: "missing_user_token",
  no_user_token: "missing_user_token",

  // — Rate limiting —
  rate_limited: "rate_limited",
  upstream_status_408: "rate_limited",
  upstream_status_429: "rate_limited",

  // — Upstream rejected the request (other status codes) —
  upstream_status: "upstream_reject",
  upstream_status_400: "upstream_reject",
  upstream_status_404: "upstream_reject",
  upstream_status_500: "upstream_reject",
  upstream_status_502: "upstream_reject",
  upstream_status_503: "upstream_reject",
  upstream_status_504: "upstream_reject",
  // The native provider itself refused the prompt or the answer (Gemini's
  // `promptFeedback.blockReason`, for instance). The request never reached the
  // model, but the decision is the upstream's, so it belongs here and not in
  // "config": re-typing the Base URL would not help.
  content_blocked: "upstream_reject",
  // The upstream refused the modality: "text-only", "does not support image",
  // "仅支持文本" (classifyErrorBriefText in proxy/error_brief.go). The request
  // reached the upstream and was rejected on its capabilities, not on a local
  // Base URL or credential problem.
  modality_rejected: "upstream_reject",
  // The upstream can only serve streaming requests: "Non-stream chat request is
  // currently not supported" (isStreamOnlyRejection in proxy/proxy_classify.go).
  // Same shape as modality_rejected — the request is fine, this channel just
  // cannot serve it — so the walk fails over and the operator sees a capability
  // refusal instead of a generic 400.
  stream_only_channel: "upstream_reject",
  // The upstream's anti-probe guard flagged the request text (short probe-like
  // prompt). The gateway fails over to another channel without cooling this
  // one; if the prefilter was active downstream, surface the same verdict.
  upstream_probe_blocked: "upstream_reject",

  // — The upstream the caller named is not usable —
  // The console's 试调 and the health probes pin one row. Every one of these
  // codes means "that row", not "some routing failure": a member switched off,
  // a parked channel, an empty key pool, a cooling row, or a row that is not
  // part of the route at all. They used to fall through to "unknown error",
  // which told the operator nothing about the channel they had just clicked.
  preferred_channel_unavailable: "pinned_upstream",
  pinned_upstream_not_member: "pinned_upstream",
  pinned_upstream_member_disabled: "pinned_upstream",
  pinned_upstream_channel_disabled: "pinned_upstream",
  pinned_upstream_no_credential: "pinned_upstream",
  pinned_upstream_cooling_down: "pinned_upstream",
  pinned_upstream_invalid_weight: "pinned_upstream",
  // The route itself has nothing usable left.
  no_eligible_upstream: "pinned_upstream",

  // — Not found —
  // classifyErrorBriefText maps upstream "model_not_found / 模型不存在 /
  // is not available for this group / does not exist" bodies to this brief.
  // Without an entry the Logs page labelled a wrong model name "unknown".
  model_not_found: "not_found",
  channel_not_found: "not_found",
  route_not_found: "not_found",
  credential_not_found: "not_found",
  plugin_not_found: "not_found",
  not_found: "not_found",

  // — Server / internal —
  internal_error: "server",
  server_error: "server",
  persistence_failure: "server",
  encryption_failed: "server",
  decrypt_failed: "server",
  response_too_large: "server",

  // — Plugin market: registry, release lookup, package download —
  // These used to arrive as "internal_error" (→ "server") with nothing logged,
  // which made an unreachable registry look like a broken gateway. Codes that
  // end in _status_NNN (an artifact host answering 403, say) are classified by
  // the status heuristics below; the rest are named here.
  plugin_market_unavailable: "network",
  plugin_release_fetch: "network",
  plugin_release_asset_unavailable: "network",
  plugin_release_version_invalid: "config",
  plugin_artifact_download: "network",
  plugin_artifact_read: "network",
  plugin_artifact_checksum_mismatch: "config",
  plugin_artifact_size_mismatch: "config",
  plugin_artifact_too_large: "config",
  plugin_manifest_entrypoint_missing: "config",
  plugin_manifest_entrypoint_invalid: "config",
  plugin_manifest_missing_entrypoint: "config",
  plugin_manifest_invalid_id: "config",
  plugin_manifest_invalid_config: "config",
  plugin_manifest_invalid_permissions: "config",
  plugin_archive_path_invalid: "config",
  plugin_archive_path_escape: "config",
  plugin_archive_symlink_rejected: "config",
  plugin_health_check_failed: "network",
  plugin_stage_create: "server",
  plugin_stage_write: "server",
  plugin_replace_failed: "server",
  plugin_entrypoint_unavailable: "server",

  // — Client cancelled / gateway attempt timeout: no retry happens because
  // the caller is gone (or the attempt budget was consumed) — surfacing
  // these as "network error" made the no-retry behavior look like a bug.
  cancelled: "cancelled",
  // Client closed the connection before response headers arrived; logged as
  // 499 + client_canceled instead of masquerading as an upstream 502.
  client_canceled: "cancelled",

  // — Stream broke mid-flight (network-shaped, retried when possible) —
  stream_interrupted: "network",

  // Upstream 2xx stream repeated the same reasoning chunk (the model got stuck
  // in a thinking loop); the gateway cuts the stream and marks the attempt
  // failed. Seen 3 times in production since 2026-12-21, previously classified
  // as "unknown" in the Logs page.
  duplicate_reasoning_content: "upstream_shape",
  // Non-stream attempts fail over on the same condition but the metric label
  // (category) "duplicate_reasoning" is what lands in error_brief there; the
  // docsgen "需要处理的差集" check flagged it as the last unclassified category.
  duplicate_reasoning: "upstream_shape",

  // An attempt that succeeded only after refreshing an expired credential
  // (401 → check-in/session refresh → replay). Not an error, but logged in
  // error_brief so the Logs page can tell why the attempt was retried.
  refresh_retry: "auth",

  // — 2xx with no usable content: silent upstream failure, failed over —
  empty_response: "empty_response",
};

function classForRaw(raw: string): ErrorClass {
  const key = raw.toLowerCase();
  // Error passthrough rules log their action as error_rule_<action>; the
  // attempt was rejected by an operator rule, so keep it in the upstream_reject
  // class instead of showing "unknown".
  if (key.startsWith("error_rule_")) return "upstream_reject";
  return CATEGORY_TO_CLASS[key] ?? "unknown";
}

/**
 * Classify an upstream HTTP status the backend logs as `upstream_status_<code>`.
 * Only the handful of codes that need a distinct class (401/403 auth, 408/429
 * rate limited) have explicit entries; every other 4xx/5xx follows the same
 * range rules instead of falling through to "unknown". Cloudflare origin
 * errors are the live case: 524 (origin timeout) ×29, 530 (origin DNS down) ×3
 * and 522 (connection timed out) ×1 in production logs had no catalog entry.
 */
function classForStatus(status: number): ErrorClass {
  const direct = CATEGORY_TO_CLASS[`upstream_status_${status}`];
  if (direct) return direct;
  if (status === 401 || status === 403) return "auth";
  if (status === 408 || status === 429) return "rate_limited";
  if (status >= 400 && status <= 599) return "upstream_reject";
  return "unknown";
}

/** Keyword → class for free-form backend messages (sentences, not categories). */
const MESSAGE_KEYWORDS: Array<[RegExp, ErrorClass]> = [
  [/no api token/i, "missing_key"],
  [/no usable.*key/i, "missing_key"],
  [/masked/i, "missing_key"],
  [/cannot.*reveal/i, "missing_key"],
  [/could not be revealed/i, "missing_key"],
  [/secret.*masked/i, "missing_key"],
  [/key list/i, "missing_key"],
  [/hidden/i, "missing_key"],
  [/unauthorized/i, "auth"],
  [/invalid access token/i, "auth"],
  [/invalid token/i, "auth"],
  [/not provided/i, "auth"],
  [/rate limit/i, "rate_limited"],
  [/too many requests/i, "rate_limited"],
  [/throttl/i, "rate_limited"],
  [/connection.*(refused|reset|closed)/i, "network"],
  [/tls/i, "network"],
  [/handshake/i, "network"],
  [/timeout/i, "network"],
  [/cannot reach/i, "network"],
  [/unreachable/i, "network"],
  [/invalid base url/i, "config"],
  [/not found/i, "not_found"],
];

/**
 * Classify an error message (backend category or HTTP status text) into the
 * unified taxonomy. Also understands "status <code>" and "HTTP <code>" shapes.
 */
export function categorizeError(raw: string): CategorizedError {
  const trimmed = (raw ?? "").trim();
  const direct = classForRaw(trimmed);
  if (direct !== "unknown") {
    return { class: direct, raw: trimmed };
  }

  // "upstream_status_429" → rate_limited; "status 503" / "HTTP 503" → class.
  const statusMatch =
    trimmed.match(/(?:^|_)status[ _]*(\d{3})$/i) ?? trimmed.match(/HTTP[ _]*(\d{3})/i);
  if (statusMatch) {
    const status = Number(statusMatch[1]);
    const cls = classForStatus(status);
    if (cls !== "unknown") {
      return { class: cls, raw: trimmed, status };
    }
  }
  const bareCode = trimmed.match(/^\d{3}$/);
  if (bareCode) {
    const status = Number(bareCode[0]);
    const cls = classForStatus(status);
    if (cls !== "unknown") {
      return { class: cls, raw: trimmed, status };
    }
  }

  // Free-form message keyword matching.
  for (const [pattern, cls] of MESSAGE_KEYWORDS) {
    if (pattern.test(trimmed)) {
      return { class: cls, raw: trimmed };
    }
  }

  return { class: "unknown", raw: trimmed };
}
