// Package proxy orchestrates routing, retries, upstream relay, and attempt logs.
package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/relay"
	"github.com/lan/meta-gateway/internal/usage"
	"github.com/lan/meta-gateway/internal/webhook"
)

// recordMemberFailure records a member failure (member cooldown + channel
// consecutive counter) and auto-disables the channel once the channel-level
// consecutive failures reach the configured threshold.
//
// Synthetic traffic (probes, the console's 试调) is excluded: a failed check is
// the answer the operator asked for, not a fault, so it must not cool a member
// down, bump the channel consecutive counter, or nudge the error rate. Cooling
// a production channel because someone pressed 试调 would be a self-inflicted
// outage, and it would lock the operator out of retrying that same row for the
// length of the cooldown.
// recordMemberFailure cools and tallies one failed route member. countChannel
// controls the channel-level consecutive-failure tally that feeds auto-disable:
// the exhausted candidate walk can fail over many members of the same channel
// inside one request, and counting each of them would let a single bad request
// trip the channel auto-disable threshold, so the walk passes false after the
// first failure recorded for that channel in the request.
func (s *Service) recordMemberFailure(req Request, memberID, channelID int64, model string, cooldown time.Duration, category string, countChannel bool) {
	if req.Probe || req.Diagnostic {
		return
	}
	if !s.faultProtectionEnabled.Load() {
		return
	}
	if err := s.db.RouteMember.RecordFailure(memberID, s.now(), cooldown, category); err != nil {
		log.Printf("proxy: record failure member_id=%d: %v", memberID, err)
	}
	if countChannel {
		s.recordChannelFailure(channelID)
	}
	s.observeError(channelID, model)
}

// recordAccountError cools every route member of the channel (all routes, not
// just the row the request hit) after an account-level failure, and skips the
// channel consecutive-failure tally on purpose. An account_error means the
// upstream account itself is unusable for now (quota / balance / link /
// suspension), which every model and route on the channel shares: cooling
// only the hit member left its siblings eligible and the next request
// re-picked the same account and failed again. The escalating
// accountErrorPenalty already keeps the channel out of rotation
// (30m → 1h → … → 24h) and the account recovers by itself once the quota
// window resets, so counting it toward auto-disable would turn a recoverable
// quota exhaustion into a permanently disabled channel.
func (s *Service) recordAccountError(req Request, channelID int64, model string, cooldown time.Duration, category string) {
	if req.Probe || req.Diagnostic {
		return
	}
	if !s.faultProtectionEnabled.Load() {
		return
	}
	if _, err := s.db.RouteMember.CoolByChannel(channelID, s.now(), cooldown, category); err != nil {
		log.Printf("proxy: record account error channel_id=%d: %v", channelID, err)
	}
	s.observeError(channelID, model)
	s.alertAccountErrorOnce(channelID, model, cooldown)
}

// accountErrorStreak returns the channel's current consecutive account-error
// count. accountErrorPenalty increments it while computing the cooldown that
// recordAccountError is handed, so streak == 1 identifies the first failure of
// a fresh outage.
func (s *Service) accountErrorStreak(channelID int64) int {
	s.accountMu.Lock()
	defer s.accountMu.Unlock()
	return s.accountFails[channelID]
}

// alertAccountErrorOnce tells the operator about an account-level failure the
// first time it hits. An upstream 403 like "insufficient_user_quota" cools
// every route member of the channel for 30 minutes and up, while the channel's
// probe still answers OK (the probe does not hit the same quota) and none of
// the alert-rule metrics (request fail rate, probe error, availability, model
// change) carries an account_error signal. In production channel 33 hit exactly
// this four times in one day and nothing surfaced it outside proxy_logs. Only
// streak == 1 alerts (escalated repeats stay quiet and the operator already
// knows); a success resets the streak via resetAccountErrorFails, so the next
// fresh outage alerts again.
func (s *Service) alertAccountErrorOnce(channelID int64, model string, cooldown time.Duration) {
	if s.accountErrorStreak(channelID) != 1 {
		return
	}
	notifier := s.notifier.Load()
	if notifier == nil {
		return
	}
	name := ""
	if s.db != nil && s.db.Channel != nil {
		if ch, err := s.db.Channel.GetByID(channelID); err == nil && ch != nil {
			name = ch.Name
		}
	}
	notifier.SendAlert(context.Background(), webhook.AlertWarning, "上游账号告警",
		fmt.Sprintf("渠道 #%d (%s) 返回账户级错误，已冷却整个渠道 %s（触发模型 %s）。请检查上游账号余额/订阅额度；成功请求后会自动恢复。",
			channelID, name, cooldown, model))
}

// recordChannelRateLimit cools every route member of the channel (all routes,
// not just the row the request hit) after an upstream 429 whose body names a
// rate-limit window ("您已达到请求数限制：1分钟内最多请求10次"). That throttle
// lives on the upstream key/account every model the channel serves shares, so
// cooling only the hit member left its siblings eligible: the same request
// then walked them into the same 429 (production: channel 3 answered 429
// three times inside one request) and the next request repeated it. Like
// recordAccountError it skips the channel consecutive-failure tally on
// purpose — a client burst hitting the upstream's own RPM limit is not a
// broken channel and must not drive it toward auto-disable; the cooldown
// simply re-opens when the upstream's window resets.
func (s *Service) recordChannelRateLimit(req Request, channelID int64, model string, cooldown time.Duration, category string) {
	if req.Probe || req.Diagnostic {
		return
	}
	if !s.faultProtectionEnabled.Load() {
		return
	}
	if _, err := s.db.RouteMember.CoolByChannel(channelID, s.now(), cooldown, category); err != nil {
		log.Printf("proxy: record rate limit channel_id=%d: %v", channelID, err)
	}
	s.observeError(channelID, model)
}

// transportPenalty implements the jitter exemption for fast transport failures
// (connection refused, TLS, DNS): the FIRST failure of a consecutive streak
// earns no member cooldown, while a repeat inside the same streak (no success
// in between) earns the full one. The error-aware score already deprioritizes
// the channel from the first failure on. Slow timeouts are handled separately
// by slowTransportPenalty — they are not jitter.
func (s *Service) transportPenalty(memberID int64, base time.Duration) time.Duration {
	s.transportMu.Lock()
	defer s.transportMu.Unlock()
	if s.transportFails[memberID] <= 0 {
		return 0
	}
	return base
}

// slowTransportThreshold is where a transport failure stops looking like
// jitter and starts looking like a timeout: the attempt already sat on a
// header or per-attempt patience window this long. Production transport
// failures are 60-180s timeouts ("http2: timeout awaiting response headers")
// or millisecond connection refusals; a 7-day sample had 28 timeouts >=30s
// against a single refusal at 134ms.
const slowTransportThreshold = 30 * time.Second

// slowTransportMaxCooldown caps the slow-timeout escalation, matching the
// model-scoped pair cap so a member that keeps timing out cannot be re-hit
// every base cooldown for hours on end.
const slowTransportMaxCooldown = 30 * time.Minute

// slowTimeoutFailureWindow keeps a slow-timeout streak alive across single
// successes. Production member 1370 answers normal requests between 180s
// timeouts (14:13/14:16/14:20/14:23 UTC) and member 1367 answers between 125s
// 524s (21:08/21:11/21:15): clearing the streak on every success kept the
// escalation at its base step, so the same member was re-hit and clients paid
// the whole timeout window again. A streak older than this window is stale and
// dropped.
const slowTimeoutFailureWindow = 30 * time.Minute

// isSlowTransportResult reports whether a transport failure took long enough
// to be a timeout rather than a quick connection blip.
func isSlowTransportResult(result *relay.Result) bool {
	return result != nil && result.LatencyMs > 0 && time.Duration(result.LatencyMs)*time.Millisecond >= slowTransportThreshold
}

// slowTransportPenalty returns the member cooldown for a transport failure that
// already cost the client a long timeout window. The jitter exemption does not
// apply: waiting 60-180s for a timeout is exactly the cost the next request
// must not pay again. The first slow failure earns the base cooldown and each
// further slow failure inside slowTimeoutFailureWindow doubles it, capped at
// slowTransportMaxCooldown. Unlike the fast-transport streak, a single success
// does not reset this one (see relaxSlowTransportStreak) so a flaky member
// cannot keep restarting at the base step.
func (s *Service) slowTransportPenalty(memberID int64, base time.Duration) time.Duration {
	if base <= 0 {
		return 0
	}
	now := s.now()
	s.transportMu.Lock()
	s.pruneSlowTransportLocked(memberID, now)
	fails := s.slowTransportFails[memberID]
	s.transportMu.Unlock()
	d := base
	for i := 0; i < fails && d < slowTransportMaxCooldown; i++ {
		d *= 2
	}
	if d > slowTransportMaxCooldown {
		d = slowTransportMaxCooldown
	}
	return d
}

// pruneSlowTransportLocked drops a slow-transport streak older than
// slowTimeoutFailureWindow, and sweeps the rest of the map once it grows past
// the threshold so stale member IDs do not accumulate. Caller holds transportMu.
func (s *Service) pruneSlowTransportLocked(memberID int64, now time.Time) {
	if last, ok := s.slowTransportLast[memberID]; ok && now.Sub(last) > slowTimeoutFailureWindow {
		delete(s.slowTransportFails, memberID)
		delete(s.slowTransportLast, memberID)
	}
	if len(s.slowTransportLast) > 256 {
		for id, at := range s.slowTransportLast {
			if now.Sub(at) > slowTimeoutFailureWindow {
				delete(s.slowTransportFails, id)
				delete(s.slowTransportLast, id)
			}
		}
	}
}

// observeSlowTransportFailure advances the member's slow-timeout streak. The
// fast-transport streak keeps its reset-on-success semantics; this one survives
// a success inside slowTimeoutFailureWindow so an interleaved healthy request
// does not hand the next one the base cooldown again.
func (s *Service) observeSlowTransportFailure(memberID int64) {
	now := s.now()
	s.transportMu.Lock()
	defer s.transportMu.Unlock()
	if s.slowTransportFails == nil {
		s.slowTransportFails = make(map[int64]int)
	}
	if s.slowTransportLast == nil {
		s.slowTransportLast = make(map[int64]time.Time)
	}
	if last, ok := s.slowTransportLast[memberID]; ok && now.Sub(last) > slowTimeoutFailureWindow {
		s.slowTransportFails[memberID] = 0
	}
	s.slowTransportFails[memberID]++
	s.slowTransportLast[memberID] = now
}

// relaxSlowTransportStreak is called after a successful relay. It leaves a
// recent slow-timeout streak alone (so the next slow failure keeps escalating)
// and drops it once it is older than slowTimeoutFailureWindow.
func (s *Service) relaxSlowTransportStreak(memberID int64) {
	now := s.now()
	s.transportMu.Lock()
	defer s.transportMu.Unlock()
	if last, ok := s.slowTransportLast[memberID]; !ok || now.Sub(last) > slowTimeoutFailureWindow {
		delete(s.slowTransportFails, memberID)
		delete(s.slowTransportLast, memberID)
	}
}

// resetSlowTransportFails clears the member's slow-transport streak outright
// (the operator cleared the member's health).
func (s *Service) resetSlowTransportFails(memberID int64) {
	s.transportMu.Lock()
	defer s.transportMu.Unlock()
	delete(s.slowTransportFails, memberID)
	delete(s.slowTransportLast, memberID)
}

// observeTransportFailure advances the member's consecutive transport-failure
// streak (cleared by resetTransportFails on a successful relay).
func (s *Service) observeTransportFailure(memberID int64) {
	s.transportMu.Lock()
	defer s.transportMu.Unlock()
	if s.transportFails == nil {
		s.transportFails = make(map[int64]int)
	}
	s.transportFails[memberID]++
}

// resetTransportFails clears the member's consecutive transport-failure streak
// after a successful relay.
func (s *Service) resetTransportFails(memberID int64) {
	s.transportMu.Lock()
	defer s.transportMu.Unlock()
	delete(s.transportFails, memberID)
}

// gatewayTimeoutMaxCooldown caps the slow gateway-timeout escalation, matching
// the slow-transport cap so a member whose origin keeps sitting on the whole
// attempt window cannot be re-hit every base cooldown for hours on end.
const gatewayTimeoutMaxCooldown = 30 * time.Minute

// isSlowGatewayTimeoutResult reports whether the edge answered with a gateway
// timeout (504/522/524) only after the origin sat on a long attempt window.
// Production 524s take ~125s before the edge gives up (proxy_logs channel 32,
// member 1367); a fast gateway timeout (immediate edge rejection) keeps the
// plain retry-after cooldown.
func isSlowGatewayTimeoutResult(result *relay.Result) bool {
	return result != nil && result.Err == nil && isGatewayTimeoutStatus(result.StatusCode) &&
		result.LatencyMs > 0 && time.Duration(result.LatencyMs)*time.Millisecond >= slowTransportThreshold
}

// slowGatewayTimeoutPenalty returns the member cooldown for a gateway timeout
// that already cost the client the whole attempt window. Like
// slowTransportPenalty there is no first-hit exemption: the wait has already
// been paid. The first slow timeout earns the base cooldown and each further
// slow one inside slowTimeoutFailureWindow doubles it, capped at
// gatewayTimeoutMaxCooldown. A success does not reset a recent streak (see
// relaxGatewayTimeoutStreak): production member 1367 answers 200s between
// 125s 524s, and resetting on those kept the member being re-hit at the base
// step over and over.
//
// The cooldown stays member-scoped on purpose: a channel can front several
// upstream models and only the model that timed out was observed to hang, so
// the whole channel is not parked. Each sibling variant keeps its own streak
// and escalates by itself if the origin really is slow for everything.
func (s *Service) slowGatewayTimeoutPenalty(memberID int64, base time.Duration) time.Duration {
	if base <= 0 {
		return 0
	}
	now := s.now()
	s.gatewayTimeoutMu.Lock()
	s.pruneGatewayTimeoutLocked(memberID, now)
	fails := s.gatewayTimeoutFails[memberID]
	s.gatewayTimeoutMu.Unlock()
	d := base
	for i := 0; i < fails && d < gatewayTimeoutMaxCooldown; i++ {
		d *= 2
	}
	if d > gatewayTimeoutMaxCooldown {
		d = gatewayTimeoutMaxCooldown
	}
	return d
}

// pruneGatewayTimeoutLocked drops a slow gateway-timeout streak older than
// slowTimeoutFailureWindow and sweeps the map once it grows past the threshold.
// Caller holds gatewayTimeoutMu.
func (s *Service) pruneGatewayTimeoutLocked(memberID int64, now time.Time) {
	if last, ok := s.gatewayTimeoutLast[memberID]; ok && now.Sub(last) > slowTimeoutFailureWindow {
		delete(s.gatewayTimeoutFails, memberID)
		delete(s.gatewayTimeoutLast, memberID)
	}
	if len(s.gatewayTimeoutLast) > 256 {
		for id, at := range s.gatewayTimeoutLast {
			if now.Sub(at) > slowTimeoutFailureWindow {
				delete(s.gatewayTimeoutFails, id)
				delete(s.gatewayTimeoutLast, id)
			}
		}
	}
}

// observeGatewayTimeoutFailure advances the member's slow gateway-timeout
// streak and records when it happened; a streak older than
// slowTimeoutFailureWindow starts over at one.
func (s *Service) observeGatewayTimeoutFailure(memberID int64) {
	now := s.now()
	s.gatewayTimeoutMu.Lock()
	defer s.gatewayTimeoutMu.Unlock()
	if s.gatewayTimeoutFails == nil {
		s.gatewayTimeoutFails = make(map[int64]int)
	}
	if s.gatewayTimeoutLast == nil {
		s.gatewayTimeoutLast = make(map[int64]time.Time)
	}
	if last, ok := s.gatewayTimeoutLast[memberID]; ok && now.Sub(last) > slowTimeoutFailureWindow {
		s.gatewayTimeoutFails[memberID] = 0
	}
	s.gatewayTimeoutFails[memberID]++
	s.gatewayTimeoutLast[memberID] = now
}

// relaxGatewayTimeoutStreak is called after a successful relay. It keeps a
// recent slow gateway-timeout streak alive (so the next slow timeout keeps
// escalating) and drops it once it is older than slowTimeoutFailureWindow.
func (s *Service) relaxGatewayTimeoutStreak(memberID int64) {
	now := s.now()
	s.gatewayTimeoutMu.Lock()
	defer s.gatewayTimeoutMu.Unlock()
	if last, ok := s.gatewayTimeoutLast[memberID]; !ok || now.Sub(last) > slowTimeoutFailureWindow {
		delete(s.gatewayTimeoutFails, memberID)
		delete(s.gatewayTimeoutLast, memberID)
	}
}

// resetGatewayTimeoutFails clears the member's slow gateway-timeout streak
// outright (the operator cleared the member's health).
func (s *Service) resetGatewayTimeoutFails(memberID int64) {
	s.gatewayTimeoutMu.Lock()
	defer s.gatewayTimeoutMu.Unlock()
	delete(s.gatewayTimeoutFails, memberID)
	delete(s.gatewayTimeoutLast, memberID)
}

// accountErrorMaxCooldown caps the escalating account-level cooldown.
const accountErrorMaxCooldown = 24 * time.Hour

// accountErrorPenalty advances the channel's consecutive account-error streak
// and returns the cooldown for this failure: the first account_error keeps
// accountErrorCooldown, each repeat after the cooldown expires doubles it up
// to accountErrorMaxCooldown. A dead account (out of quota/balance) does not
// heal on its own, so a fixed 30m cooldown would re-pick it every half hour
// and fail again; the streak resets on a successful relay
// (resetAccountErrorFails) or when the operator clears the member's health.
//
// persist writes the streak to the channel row as well. The streak is channel
// state, not process state, and it used to live in this map alone: every
// deploy restarts the proxy, so a still-dead account went back to the 30m base
// window and the next request failed the same way. Production showed 12 x 403
// "banned" from one channel over 7h, each one in a fresh process — the
// documented escalation never happened. Probes and diagnostics pass
// persist=false: they must not arm a longer window for real traffic.
// applyAccountErrorWindow returns the cool-down to apply for an account-level
// failure: the escalating account window when the failure comes from real
// traffic, or the penalty already computed when it comes from a probe or a
// diagnostic.
//
// Probes and diagnostics only reached accountErrorPenalty for its return value,
// but calling it also advanced the in-memory streak. Every cooling writer already
// ignores probe traffic, so that side effect was pure pollution: two probe
// failures in one process left the streak at 2, and the next real failure was
// computed as 3 and parked the channel for 2h instead of the 30m base the probe
// was documented not to arm. They now skip the escalation entirely.
func (s *Service) applyAccountErrorWindow(channelID int64, escalate bool, current time.Duration) time.Duration {
	if !escalate {
		return current
	}
	return s.accountErrorPenalty(channelID, true)
}

func (s *Service) accountErrorPenalty(channelID int64, persist bool) time.Duration {
	s.accountMu.Lock()
	defer s.accountMu.Unlock()
	if s.accountFails == nil {
		s.accountFails = make(map[int64]int)
	}
	n := s.accountFails[channelID] + 1
	if persist && channelID > 0 && s.db != nil && s.db.Channel != nil {
		if persisted, err := s.db.Channel.BumpAccountErrorStreak(channelID); err != nil {
			log.Printf("proxy: persist account error streak channel=%d: %v", channelID, err)
		} else if persisted > n {
			n = persisted
		}
	}
	s.accountFails[channelID] = n
	penalty := accountErrorCooldown
	for i := 1; i < n && penalty < accountErrorMaxCooldown; i++ {
		penalty *= 2
		if penalty > accountErrorMaxCooldown {
			penalty = accountErrorMaxCooldown
		}
	}
	return penalty
}

// resetAccountErrorFails drops the in-memory account-error streak after a
// successful relay. The persisted copy is cleared by the same success path's
// RecordRelaySuccess (one UPDATE next to consecutive_failures), so this stays
// a map delete instead of a second write per request.
func (s *Service) resetAccountErrorFails(channelID int64) {
	s.accountMu.Lock()
	defer s.accountMu.Unlock()
	delete(s.accountFails, channelID)
}

// ClearMemberRuntime drops the in-memory routing state that mirrors a route
// member's persisted health. The admin "clear health" action used to clear only
// the DB rows, so the next failure resumed the old streaks: an account_error
// jumped straight back to the doubled penalty instead of the 30m base, a
// transport failure lost its first-failure exemption, and a model-scoped
// cooldown kept the member parked for that model until it expired on its own —
// the button looked like it had not worked. accountError tells the caller that
// the cleared row's last error was an account-level failure, whose cooldown is
// channel-wide, so the channel's account-error streak is released too.
func (s *Service) ClearMemberRuntime(memberID, channelID int64, accountError bool) {
	if s == nil {
		return
	}
	if memberID > 0 {
		s.resetTransportFails(memberID)
		s.resetSlowTransportFails(memberID)
		s.resetGatewayTimeoutFails(memberID)
		s.clearMemberModelCooldowns(memberID)
	}
	if accountError && channelID > 0 {
		s.resetAccountErrorFails(channelID)
		// The persisted streak is what arms the doubled penalty, so clearing
		// only the map would leave the next real failure back on 1h+ while the
		// rows the operator just cleared look healthy.
		if s.db != nil && s.db.Channel != nil {
			if err := s.db.Channel.ResetAccountErrorStreak(channelID); err != nil {
				log.Printf("proxy: clear account error streak channel=%d: %v", channelID, err)
			}
		}
	}
}

// recordChannelFailure increments the channel consecutive-failure counter and
// auto-disables the channel once the threshold is reached.
func (s *Service) recordChannelFailure(channelID int64) {
	threshold := int(s.autoDisableThreshold.Load())
	if threshold <= 0 || channelID <= 0 {
		return
	}
	count, err := s.db.Channel.RecordRelayFailure(channelID)
	if err != nil {
		log.Printf("proxy: channel relay failure channel_id=%d: %v", channelID, err)
		return
	}
	if count >= threshold {
		transitioned, err := s.db.Channel.AutoDisable(channelID)
		if err != nil {
			log.Printf("proxy: auto disable channel_id=%d: %v", channelID, err)
		} else if !transitioned {
			// Another request already disabled this channel (or it was parked by
			// its usage limit / disabled by hand). Do not fire a duplicate
			// "auto disabled" alert.
			log.Printf("proxy: channel_id=%d reached %d consecutive failures but is no longer enabled; skip alert", channelID, count)
		} else if notifier := s.notifier.Load(); notifier != nil {
			name := ""
			if ch, err := s.db.Channel.GetByID(channelID); err == nil && ch != nil {
				name = ch.Name
			}
			notifier.Notify(context.Background(), webhook.ChannelDisabled, channelID, name,
				fmt.Sprintf("%d consecutive failures", count))
			// Request-failure alert through the full matrix (bark/serverchan/
			// telegram/smtp too, not just the legacy webhook URL).
			notifier.SendAlert(context.Background(), webhook.AlertWarning, "请求失败告警",
				fmt.Sprintf("渠道 #%d (%s) 连续 %d 次失败，已自动禁用。", channelID, name, count))
		}
	}
}

// recordMemberSuccess resets the channel consecutive-failure counter.
func (s *Service) recordMemberSuccess(channelID int64) {
	if channelID <= 0 {
		return
	}
	if err := s.db.Channel.RecordRelaySuccess(channelID); err != nil {
		log.Printf("proxy: channel relay success channel_id=%d: %v", channelID, err)
	}
}

// recordAttempt writes one attempt row. keyFP/keyID describe the upstream
// credential that served it (empty/0 when the attempt failed before reaching a
// key): the fingerprint identifies the key material, the id names the row the
// console shows. The secret itself is never passed here.
// markRealCall records the moment the upstream last received a request on this
// channel — the clock a site's "no call for N days" ban counts against, and the
// input the keepalive scheduler reads.
//
// It is called from recordAttempt, the one place every attempt passes through,
// so client traffic, model probes and keepalives all feed one clock with no
// per-path wiring to forget. An HTTP status is the test for "it arrived": a
// transport failure (no status) never reached the upstream, while a 429 arrived
// just as much as a 200 did.
//
// The write is throttled per channel in memory: the window is measured in days,
// and one UPDATE per attempt would serialise SQLite's single writer for a value
// a minute-old row already answers.
func (s *Service) markRealCall(channelID int64, at time.Time) {
	if channelID <= 0 || s.db == nil {
		return
	}
	s.realCallMu.Lock()
	if s.lastRealCallAt == nil {
		s.lastRealCallAt = make(map[int64]time.Time)
	}
	if last, ok := s.lastRealCallAt[channelID]; ok && at.Sub(last) < realCallMarkInterval {
		s.realCallMu.Unlock()
		return
	}
	s.lastRealCallAt[channelID] = at
	s.realCallMu.Unlock()

	if err := s.db.Channel.MarkRealCall(channelID, at); err != nil {
		log.Printf("proxy: mark real call channel=%d: %v", channelID, err)
	}
}

// realCallMarkInterval is how stale the recorded clock may be. A minute keeps a
// 15-day window exact while collapsing a burst of traffic into a single write.
const realCallMarkInterval = time.Minute

func (s *Service) recordAttempt(req Request, candidate domain.RoutingCandidate, attempt int, result *relay.Result, category string, keyFP string, keyID int64) {
	// The idle clock starts here, before the probe early-return below: a probe is
	// synthetic to us but it is a real request to the site, and it resets the
	// same counter a client request would.
	if result != nil && result.StatusCode > 0 {
		s.markRealCall(candidate.Channel.ID, s.now())
	}
	// Probes are synthetic; logging them would flood the proxy log with
	// traffic no client asked for. Their outcome lives in probe_results.
	if req.Probe {
		return
	}
	status := result.StatusCode
	if status == 0 && result.Err != nil {
		status = http.StatusBadGateway
	} else if status == 0 {
		status = http.StatusOK
	}
	errorBrief := errorBriefForAttempt(result, status, category)
	logID, err := s.db.ProxyLog.Insert(&domain.ProxyLog{
		RequestID: req.RequestID,
		ChannelID: candidate.Channel.ID,
		RouteID:   candidate.Member.RouteID,
		MemberID:  candidate.Member.ID,
		CompletionOutcome: func() string {
			if result.Err != nil || status < 200 || status >= 300 {
				return "failed"
			}
			return "pending"
		}(),
		RequestKind: func() string {
			if req.Diagnostic {
				return "diagnostic"
			}
			return "traffic"
		}(),
		Model:                 req.Model,
		UpstreamModel:         req.UpstreamModel,
		FallbackFrom:          req.FallbackFrom,
		UpstreamURL:           req.UpstreamURLActual,
		Status:                status,
		LatencyMs:             result.LatencyMs,
		Attempt:               attempt,
		KeyRetries:            req.KeyRetries,
		ErrorBrief:            errorBrief,
		ErrorDetail:           attemptErrorDetail(result),
		DownstreamKeyID:       req.DownstreamKeyID,
		PromptTokens:          req.PromptTokens,
		CompletionTokens:      req.CompletionTokens,
		TotalTokens:           req.TotalTokens,
		Stream:                req.Stream,
		Path:                  req.OpenAIPath,
		SessionKey:            req.SessionKey,
		ReasoningEffort:       req.ReasoningEffort,
		MappedReasoningEffort: req.MappedReasoningEffort,
		KeyFingerprint:        keyFP,
		UpstreamKeyID:         keyID,
		UpstreamRequestID:     upstreamRequestID(result),
	})
	if err != nil {
		log.Printf("proxy: record attempt request_id=%s channel_id=%d attempt=%d: %v", req.RequestID, candidate.Channel.ID, attempt, err)
	}
	// Fold this request's earlier attempts into the row just written: the
	// console lists one entry per request instead of one per channel tried, and
	// reads the folded rows back as the failover chain. Best-effort — losing the
	// merge costs a duplicate-looking list, not the request's record.
	if err == nil {
		if mergeErr := s.db.ProxyLog.MarkSuperseded(req.RequestID, logID); mergeErr != nil {
			log.Printf("proxy: merge attempts request_id=%s keep_id=%d: %v", req.RequestID, logID, mergeErr)
		}
	}
	result.AttemptLogID = logID
	// Live-trace failover chain: finalize this round's entry so the console
	// shows A✗ → B✗ → C instead of only the current channel.
	if observer := s.liveTraceObserver.Load(); observer != nil && req.RequestID != "" {
		ok := result.Err == nil && result.StatusCode >= 200 && result.StatusCode < 300
		(*observer).RoundOutcome(req.RequestID, attempt, candidate.Channel.Name, ok, category)
	}
}

// attemptErrorDetail extracts a short excerpt of what the upstream actually
// returned for a failed attempt — the error body text for HTTP failures, or
// the transport error string when nothing arrived. Successes and live stream
// bodies are left untouched (only non-2xx bodies are buffered, so reading
// them is safe). Credential-looking fragments are masked before the excerpt is
// kept: transport errors quote the full request URL (a channel may carry its key
// in the query string) and relays echo the offending key back in the body, and
// this text is stored in proxy_logs where members can read it.
func attemptErrorDetail(result *relay.Result) string {
	if result == nil {
		return ""
	}
	var text string
	switch {
	case result.Err != nil:
		text = result.Err.Error()
	case result.StatusCode >= 400 && result.Body != nil:
		text = modelNotFoundText(result)
	default:
		return ""
	}
	text = redactSecrets(strings.TrimSpace(text))
	if len(text) > 600 {
		text = text[:600]
		for len(text) > 0 && !utf8.ValidString(text) {
			text = text[:len(text)-1]
		}
	}
	return text
}

// RecordUsage persists metered tokens for a completed relay response.
func (s *Service) RecordUsage(req Request, channelID int64, status int, tokens usage.Tokens) {
	// Stable-first promotion: successful traffic on a grayscale channel counts
	// toward graduation; the store clears the mark when the threshold is met
	// with no consecutive failures.
	if status >= 200 && status < 300 {
		modelGrayHandled := false
		if req.RouteID > 0 && s.db != nil && s.db.Route != nil {
			if route, err := s.db.Route.GetByID(req.RouteID); err != nil {
				log.Printf("proxy: model gray lookup route=%d: %v", req.RouteID, err)
			} else if route != nil && route.StableFirst != nil {
				modelGrayHandled = true
				if *route.StableFirst && req.GrayAttempt {
					threshold := int(s.grayPromoteRequests.Load())
					if route.StableFirstPromoteRequests != nil {
						threshold = *route.StableFirstPromoteRequests
					}
					if promoted, err := s.db.Route.RecordGraySuccess(req.RouteID, threshold); err != nil {
						log.Printf("proxy: model gray success route=%d: %v", req.RouteID, err)
					} else if promoted {
						log.Printf("proxy: model route %d promoted from stable-first grayscale", req.RouteID)
					}
				}
			}
		}
		if !modelGrayHandled {
			if threshold := int(s.grayPromoteRequests.Load()); threshold > 0 && s.db != nil && s.db.Channel != nil {
				if promoted, err := s.db.Channel.RecordGraySuccess(channelID, threshold); err != nil {
					log.Printf("proxy: gray success channel_id=%d: %v", channelID, err)
				} else if promoted {
					log.Printf("proxy: channel %d promoted from stable-first grayscale", channelID)
				}
			}
		}
	}
	total := tokens.TotalTokens
	if total <= 0 {
		total = tokens.PromptTokens + tokens.CompletionTokens
	}
	if s.db == nil {
		return
	}
	// Missing usage cannot suppress a successful fixed fee. Failed responses
	// without measured usage never incur a call charge. Keep zero token quotas.
	if total <= 0 && (!tokens.Valid() && (status < 200 || status >= 300)) {
		return
	}
	// Billing: local unit prices × model ratio, computed and persisted at
	// record time so bills are stable even if prices are edited later.
	record := &domain.UsageRecord{
		UserID:              req.UserID,
		RequestID:           req.RequestID,
		DownstreamKeyID:     req.DownstreamKeyID,
		ChannelID:           channelID,
		Model:               req.Model,
		Path:                req.OpenAIPath,
		Stream:              req.Stream,
		PromptTokens:        tokens.PromptTokens,
		CompletionTokens:    tokens.CompletionTokens,
		TotalTokens:         total,
		CacheReadTokens:     tokens.CacheReadTokens,
		CacheCreationTokens: tokens.CacheCreationTokens,
		Status:              status,
	}
	// Tenant group for group-quota accrual (same transaction).
	if req.DownstreamKeyID > 0 && s.db.DownstreamKey != nil {
		if key, err := s.db.DownstreamKey.GetByID(req.DownstreamKeyID); err == nil && key != nil {
			record.GroupName = key.GroupName
		}
	}
	record.Cost, record.BillingStatus, record.BillingEvidence = s.billingDecision(req, tokens)
	if record.BillingStatus == "unpriced" && total <= 0 {
		// Zero-token records carry no chargeable usage; settle them at zero so
		// the unpriced coverage metric does not get pinned by them forever.
		record.Cost, record.BillingStatus, record.BillingEvidence = 0, "settled", `{"zero_tokens":true}`
	}
	// Usage row, downstream-key quota increment, and proxy-log token backfill
	// commit in one transaction (store.RecordRelayUsage), so a partial failure
	// can never leave metered usage without its quota charge.
	if err := s.db.RecordRelayUsage(record, req.DownstreamKeyID); err != nil {
		log.Printf("proxy: record usage request_id=%s: %v", req.RequestID, err)
	}
}

func (s *Service) billingCost(req Request, tokens usage.Tokens) float64 {
	cost, _, _ := s.billingDecision(req, tokens)
	return cost
}

func (s *Service) billingDecision(req Request, tokens usage.Tokens) (float64, string, string) {
	if s.db == nil {
		return 0, "calculation_error", ""
	}
	var layer domain.PriceLayer
	var priced bool
	if req.BillingSnapshot == nil {
		layer, priced = s.priceLayer(req)
	}
	ratio, at := 1.0, time.Now()
	if req.BillingSnapshot != nil {
		layer, ratio, at = req.BillingSnapshot.Layer, req.BillingSnapshot.Ratio, req.BillingSnapshot.At
		priced = layer.Priced()
	} else if s.db.ModelRatio != nil {
		if value, err := s.db.ModelRatio.GetRatio(req.Model); err == nil {
			ratio = value
		}
	}
	estimatedCatalog := false
	if !priced && s.catalogPriceEstimate.Load() {
		if catLayer, ok := s.catalogReferenceLayer(req); ok {
			layer = catLayer
			priced = true
			estimatedCatalog = true
		}
	}
	if !priced {
		return 0, "unpriced", ""
	}
	input := tokens.BillingInputTokens()
	rates := layer.Rates(input, at)
	ordinary := max(input-max(tokens.CacheCreationTokens, 0), 0)
	cost, valid := domain.DecimalCharge(rates, ordinary, tokens.CompletionTokens, tokens.CacheReadTokens, tokens.CacheCreationTokens, ratio)
	status := "settled"
	if !valid {
		cost, status = 0, "calculation_error"
	} else if layer.State == "free" {
		status = "explicitly_free"
	} else if layer.State == "explicit" && layer.Mode != "request" && ((tokens.CacheReadTokens > 0 && !layer.CachePresent && len(layer.Tiers) == 0) || (tokens.CacheCreationTokens > 0 && layer.CacheWrite == nil)) {
		cost, status = 0, "price_missing"
	} else if tokens.Estimated || estimatedCatalog {
		status = "estimated"
	} else if !tokens.Valid() && rates.PerRequest == 0 {
		status = "usage_missing"
	}
	evidenceMap := map[string]any{"owner": layer.Owner, "revision": layer.Revision, "source": layer.Source, "quote_id": layer.QuoteID, "rule_state": layer.State, "rates": rates, "ratio": ratio, "evaluated_at": at, "usage_source": tokens.Source(), "ordinary_input_tokens": ordinary, "cache_read_tokens": tokens.CacheReadTokens, "cache_write_tokens": tokens.CacheCreationTokens}
	if drift := tokens.TotalDrift(); drift != 0 {
		// The upstream's total_tokens contradicts its own prompt/completion split.
		// The counts stay as reported; the drift is recorded so a misreporting
		// relay can be traced from the ledger instead of from a manual recount.
		evidenceMap["total_drift_tokens"] = drift
	}
	if estimatedCatalog {
		evidenceMap["estimated"] = true
		evidenceMap["estimate_source"] = "catalog_reference"
		if layer.ReferenceModel != "" {
			evidenceMap["reference_model"] = layer.ReferenceModel
		}
		if layer.MatchKind != "" {
			evidenceMap["match_kind"] = layer.MatchKind
		}
	}
	evidence, _ := json.Marshal(evidenceMap)
	return cost, status, string(evidence)
}

// catalogReferenceLayer builds an estimated price layer from the newest usable
// catalog reference quote for the request model (falling back to the upstream
// model when a route maps it). Reference prices are USD per million tokens;
// PriceLayer rates are USD per thousand.
func (s *Service) catalogReferenceLayer(req Request) (domain.PriceLayer, bool) {
	if s.db == nil {
		return domain.PriceLayer{}, false
	}
	return s.db.CatalogReferenceLayerForModels(req.Model, req.UpstreamModel)
}

// Explicit rules freeze when the serving member is chosen. Legacy rules keep
// their historical finish-time behavior until the operator replaces them.
func (s *Service) freezeBilling(req Request) *BillingSnapshot {
	layer, _ := s.priceLayer(req)
	if layer.State == "legacy" {
		return nil
	}
	ratio := 1.0
	if r, err := s.db.ModelRatio.GetRatio(req.Model); err == nil {
		ratio = r
	}
	return &BillingSnapshot{Layer: layer, Ratio: ratio, At: time.Now()}
}

// priceLayer resolves the price layer in force for a request: the member that
// served it, else the model's own metadata.
//
// A layer that cannot be read is logged and skipped rather than fatal. The
// second return value answers "is anything priced here", which is deliberately
// NOT the same as "are the flat columns non-zero" — see billingCost.
func (s *Service) priceLayer(req Request) (domain.PriceLayer, bool) {
	if s.db.ModelMetadata == nil {
		return domain.PriceLayer{}, false
	}
	upstream := req.UpstreamModel
	// Internal callers may only carry the member id. Public relay callbacks
	// pass the actual attempt model, avoiding this extra lookup on that path.
	if upstream == "" && req.MemberID > 0 && s.db.RouteMember != nil {
		if member, err := s.db.RouteMember.GetByID(req.MemberID); err == nil && member != nil {
			var routeMapping string
			if s.db.Route != nil {
				if route, err := s.db.Route.GetByID(member.RouteID); err == nil && route != nil {
					routeMapping = route.MappingJSON
				}
			}
			upstream = domain.ResolveUpstreamModel(req.Model, member.MappingJSON, routeMapping)
		}
	}
	layer, priced, err := s.db.ResolveBillingLayer(req.Model, upstream, req.MemberID)
	if err != nil {
		log.Printf("proxy: model prices model=%s: %v", req.Model, err)
	}
	return layer, priced
}

// RecordStreamFailure marks the member that served a stream as failed after the
// upstream connection broke mid-stream. The partial response is already on the
// wire, so the current request cannot be retried, but cooling the member down
// makes the next request fail over to a healthier channel.
func (s *Service) RecordStreamFailure(memberID int64) {
	if !s.faultProtectionEnabled.Load() {
		return
	}
	cooldown := time.Duration(s.cooldownNs.Load())
	if err := s.db.RouteMember.RecordFailure(memberID, s.now(), cooldown, "stream_interrupted"); err != nil {
		log.Printf("proxy: record stream failure member_id=%d: %v", memberID, err)
	}
}
