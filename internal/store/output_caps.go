package store

import (
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// ChannelOutputCap is the silent output ceiling learned for one upstream
// channel/model pair: the member ended with finish_reason=length before the
// client's output budget was spent, and emitted this many completion tokens.
type ChannelOutputCap struct {
	ChannelID    int64  `json:"channel_id"`
	ChannelName  string `json:"channel_name"`
	Model        string `json:"model"`
	CapTokens    int    `json:"cap_tokens"`
	Source       string `json:"source"`
	Observations int    `json:"observations"`
	FirstSeen    string `json:"first_seen"`
	LastSeen     string `json:"last_seen"`
}

// ChannelOutputCapStore persists learned silent output ceilings.
type ChannelOutputCapStore struct{ db *sql.DB }

// Record upserts the observed ceiling for a channel/model pair. Repeated
// observations refresh last_seen and bump observations; the most recent
// ceiling wins so an upstream that changes its limit overwrites the old one.
func (s *ChannelOutputCapStore) Record(channelID int64, model string, capTokens int, source string) error {
	if channelID <= 0 || model == "" || capTokens <= 0 {
		return nil
	}
	if source == "" {
		source = "relay"
	}
	now := time.Now().UTC().Format(time.RFC3339)
	_, err := s.db.Exec(`INSERT INTO channel_output_caps
		(channel_id, model, cap_tokens, source, observations, first_seen, last_seen)
		VALUES (?, ?, ?, ?, 1, ?, ?)
		ON CONFLICT(channel_id, model) DO UPDATE SET
			cap_tokens = excluded.cap_tokens,
			source = excluded.source,
			observations = channel_output_caps.observations + 1,
			last_seen = excluded.last_seen`,
		channelID, model, capTokens, source, now, now)
	if err != nil {
		return fmt.Errorf("channel output cap record: %w", err)
	}
	return nil
}

// Get returns the recorded ceiling for a channel/model pair, or (nil, nil)
// when none has been learned.
func (s *ChannelOutputCapStore) Get(channelID int64, model string) (*ChannelOutputCap, error) {
	row := s.db.QueryRow(`SELECT channel_id, model, cap_tokens, source, observations, first_seen, last_seen
		FROM channel_output_caps WHERE channel_id = ? AND model = ?`, channelID, model)
	var c ChannelOutputCap
	if err := row.Scan(&c.ChannelID, &c.Model, &c.CapTokens, &c.Source, &c.Observations, &c.FirstSeen, &c.LastSeen); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("channel output cap get: %w", err)
	}
	return &c, nil
}

// List returns every learned ceiling, most recently observed first. The
// channel name comes along so the console can label a ceiling with something
// an operator recognises instead of a bare id.
func (s *ChannelOutputCapStore) List() ([]ChannelOutputCap, error) {
	rows, err := s.db.Query(`SELECT c.channel_id, COALESCE(ch.name, ''), c.model, c.cap_tokens, c.source, c.observations, c.first_seen, c.last_seen
		FROM channel_output_caps c
		LEFT JOIN channels ch ON ch.id = c.channel_id
		ORDER BY c.last_seen DESC, c.channel_id, c.model`)
	if err != nil {
		return nil, fmt.Errorf("channel output cap list: %w", err)
	}
	defer rows.Close()
	out := []ChannelOutputCap{}
	for rows.Next() {
		var c ChannelOutputCap
		if err := rows.Scan(&c.ChannelID, &c.ChannelName, &c.Model, &c.CapTokens, &c.Source, &c.Observations, &c.FirstSeen, &c.LastSeen); err != nil {
			return nil, fmt.Errorf("channel output cap list scan: %w", err)
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// Delete removes a learned ceiling (e.g. after the upstream raised its limit).
func (s *ChannelOutputCapStore) Delete(channelID int64, model string) error {
	if _, err := s.db.Exec(`DELETE FROM channel_output_caps WHERE channel_id = ? AND model = ?`, channelID, model); err != nil {
		return fmt.Errorf("channel output cap delete: %w", err)
	}
	return nil
}

// DeleteByChannel removes every learned ceiling of one channel and returns how
// many rows went away. The upstream behind a channel can change (new base URL,
// credential or request rewrite); ceilings measured before that change belong
// to the old upstream and must not keep steering long requests away from it.
func (s *ChannelOutputCapStore) DeleteByChannel(channelID int64) (int64, error) {
	if channelID <= 0 {
		return 0, nil
	}
	res, err := s.db.Exec(`DELETE FROM channel_output_caps WHERE channel_id = ?`, channelID)
	if err != nil {
		return 0, fmt.Errorf("channel output cap delete by channel: %w", err)
	}
	n, _ := res.RowsAffected()
	return n, nil
}

// MemberOutputAcceptance is the long-output acceptance verdict persisted for
// one route member.
type MemberOutputAcceptance struct {
	MemberID         int64  `json:"member_id"`
	ChannelID        int64  `json:"channel_id"`
	ChannelName      string `json:"channel_name"`
	RouteID          int64  `json:"route_id"`
	Model            string `json:"model"`
	UpstreamModel    string `json:"upstream_model"`
	OK               bool   `json:"ok"`
	CompletionTokens int    `json:"completion_tokens"`
	CapTokens        int    `json:"cap_tokens"`
	Detail           string `json:"detail"`
	CheckedAt        string `json:"checked_at"`
	// Attempts counts consecutive transient failures (429, 5xx, network).
	// NextRetryAt is set while the member waits for its next retry; an empty
	// value means the verdict is settled for good (passed, capped, or a
	// deterministic 4xx) and the member leaves the pending set. A member that
	// spent its attempt budget keeps its failed verdict but gets a long
	// recheck deadline here, so an outage that outlasts the retry window is
	// re-verified later instead of being excluded forever.
	Attempts    int    `json:"attempts"`
	NextRetryAt string `json:"next_retry_at"`
}

// PendingAcceptanceMember is a newly added enabled route member that has not
// received a long-output acceptance run yet, or whose last run failed for a
// transient reason and whose backoff has elapsed.
type PendingAcceptanceMember struct {
	MemberID    int64  `json:"member_id"`
	ChannelID   int64  `json:"channel_id"`
	ChannelName string `json:"channel_name"`
	RouteID     int64  `json:"route_id"`
	Model       string `json:"model"`
	Attempts    int    `json:"attempts"`
}

// OutputAcceptanceStore persists per-member acceptance verdicts.
type OutputAcceptanceStore struct{ db *sql.DB }

// Record upserts one member's acceptance verdict.
func (s *OutputAcceptanceStore) Record(m *MemberOutputAcceptance) error {
	if m == nil || m.MemberID <= 0 {
		return nil
	}
	checked := m.CheckedAt
	if checked == "" {
		checked = time.Now().UTC().Format(time.RFC3339)
	}
	ok := 0
	if m.OK {
		ok = 1
	}
	_, err := s.db.Exec(`INSERT INTO member_output_acceptance
		(member_id, channel_id, route_id, model, upstream_model, ok, completion_tokens, cap_tokens, detail, checked_at, attempts, next_retry_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(member_id) DO UPDATE SET
			channel_id = excluded.channel_id,
			route_id = excluded.route_id,
			model = excluded.model,
			upstream_model = excluded.upstream_model,
			ok = excluded.ok,
			completion_tokens = excluded.completion_tokens,
			cap_tokens = excluded.cap_tokens,
			detail = excluded.detail,
			checked_at = excluded.checked_at,
			attempts = excluded.attempts,
			next_retry_at = excluded.next_retry_at`,
		m.MemberID, m.ChannelID, m.RouteID, m.Model, m.UpstreamModel, ok, m.CompletionTokens, m.CapTokens, m.Detail, checked, m.Attempts, m.NextRetryAt)
	if err != nil {
		return fmt.Errorf("output acceptance record: %w", err)
	}
	return nil
}

// Get returns one member's verdict, or (nil, nil) when it has no record.
func (s *OutputAcceptanceStore) Get(memberID int64) (*MemberOutputAcceptance, error) {
	row := s.db.QueryRow(`SELECT member_id, channel_id, route_id, model, upstream_model, ok, completion_tokens, cap_tokens, detail, checked_at, attempts, next_retry_at
		FROM member_output_acceptance WHERE member_id = ?`, memberID)
	var m MemberOutputAcceptance
	var ok int
	if err := row.Scan(&m.MemberID, &m.ChannelID, &m.RouteID, &m.Model, &m.UpstreamModel, &ok, &m.CompletionTokens, &m.CapTokens, &m.Detail, &m.CheckedAt, &m.Attempts, &m.NextRetryAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("output acceptance get: %w", err)
	}
	m.OK = ok != 0
	return &m, nil
}

// Delete forgets one member's verdict so the acceptance sweep checks it again
// on its next pass. Used when an operator fixes an upstream and wants the
// re-check to happen on demand instead of waiting for a new member.
func (s *OutputAcceptanceStore) Delete(memberID int64) error {
	if memberID <= 0 {
		return nil
	}
	if _, err := s.db.Exec(`DELETE FROM member_output_acceptance WHERE member_id = ?`, memberID); err != nil {
		return fmt.Errorf("output acceptance delete: %w", err)
	}
	return nil
}

// DeleteByChannel forgets every member verdict of one channel and returns how
// many rows went away. Used when the channel's upstream changes (the verdicts
// were measured against the old one, so the members should be re-checked) and
// when a channel is deleted (the table has no foreign key to cascade).
func (s *OutputAcceptanceStore) DeleteByChannel(channelID int64) (int64, error) {
	if channelID <= 0 {
		return 0, nil
	}
	res, err := s.db.Exec(`DELETE FROM member_output_acceptance WHERE channel_id = ?`, channelID)
	if err != nil {
		return 0, fmt.Errorf("output acceptance delete by channel: %w", err)
	}
	n, _ := res.RowsAffected()
	return n, nil
}

// PurgeOrphans deletes verdicts whose route member is gone. Members vanish
// through route deletion (foreign-key cascade), single member deletion and
// group deletion, while member_output_acceptance carries no foreign key, so
// those rows would otherwise sit in the table forever.
func (s *OutputAcceptanceStore) PurgeOrphans() (int64, error) {
	res, err := s.db.Exec(`DELETE FROM member_output_acceptance
		WHERE NOT EXISTS (SELECT 1 FROM route_members rm WHERE rm.id = member_output_acceptance.member_id)`)
	if err != nil {
		return 0, fmt.Errorf("output acceptance purge orphans: %w", err)
	}
	n, _ := res.RowsAffected()
	return n, nil
}

// Counts returns how many verdicts exist and how many of them failed,
// regardless of which slice a filtered list asks for.
func (s *OutputAcceptanceStore) Counts() (total, failed int, err error) {
	err = s.db.QueryRow(`SELECT count(*), COALESCE(SUM(CASE WHEN ok = 0 THEN 1 ELSE 0 END), 0)
		FROM member_output_acceptance`).Scan(&total, &failed)
	if err != nil {
		return 0, 0, fmt.Errorf("output acceptance counts: %w", err)
	}
	return total, failed, nil
}

// ListFiltered returns verdicts, newest check first. A non-nil ok narrows the
// list to failing (false) or passing (true) verdicts, and limit > 0 caps the
// rows. The console panel only needs the failing tail, so it never has to pull
// (or re-sort) every verdict on the box.
func (s *OutputAcceptanceStore) ListFiltered(ok *bool, limit int) ([]MemberOutputAcceptance, error) {
	query := `SELECT a.member_id, a.channel_id, COALESCE(c.name, ''), a.route_id, a.model, a.upstream_model, a.ok, a.completion_tokens, a.cap_tokens, a.detail, a.checked_at, a.attempts, a.next_retry_at
		FROM member_output_acceptance a
		LEFT JOIN channels c ON c.id = a.channel_id`
	args := []any{}
	if ok != nil {
		query += ` WHERE a.ok = ?`
		want := 0
		if *ok {
			want = 1
		}
		args = append(args, want)
	}
	query += ` ORDER BY a.checked_at DESC, a.member_id DESC`
	if limit > 0 {
		query += ` LIMIT ?`
		args = append(args, limit)
	}
	rows, err := s.db.Query(query, args...)
	if err != nil {
		return nil, fmt.Errorf("output acceptance list: %w", err)
	}
	defer rows.Close()
	out := []MemberOutputAcceptance{}
	for rows.Next() {
		var m MemberOutputAcceptance
		var ok int
		if err := rows.Scan(&m.MemberID, &m.ChannelID, &m.ChannelName, &m.RouteID, &m.Model, &m.UpstreamModel, &ok, &m.CompletionTokens, &m.CapTokens, &m.Detail, &m.CheckedAt, &m.Attempts, &m.NextRetryAt); err != nil {
			return nil, fmt.Errorf("output acceptance list scan: %w", err)
		}
		m.OK = ok != 0
		out = append(out, m)
	}
	return out, rows.Err()
}

// List returns every acceptance verdict, newest check first.
func (s *OutputAcceptanceStore) List() ([]MemberOutputAcceptance, error) {
	return s.ListFiltered(nil, 0)
}

// Pending returns enabled route members that still need a long-output
// acceptance run: members with no verdict yet, plus members whose last run
// failed for a transient reason and whose backoff deadline has passed. A
// transient failure (429, 5xx, network) must not remove a healthy member from
// the sweep forever, so it is retried instead of being settled. Channels opted
// out of probes are skipped, and disabled routes/members are ignored so the
// sweep only spends tokens on live members. Members still cooling down and
// channels that are switched off are also skipped: the sweep would only burn a
// batch slot on a row that cannot be called, starving the live members queued
// behind it. Wildcard routes (model_pattern with * or ?) are skipped as well:
// there is no single concrete model to ask an upstream for, so probing the
// literal pattern can only come back 4xx and pin a permanent failed verdict on
// a perfectly healthy member.
func (s *OutputAcceptanceStore) Pending(limit int) ([]PendingAcceptanceMember, error) {
	if limit <= 0 {
		limit = 2
	}
	rows, err := s.db.Query(`SELECT rm.id, rm.route_id, rm.channel_id, COALESCE(c.name, ''), r.model_pattern, COALESCE(a.attempts, 0)
		FROM route_members rm
		JOIN routes r ON r.id = rm.route_id
		JOIN channels c ON c.id = rm.channel_id
		LEFT JOIN member_output_acceptance a ON a.member_id = rm.id
		WHERE `+pendingAcceptanceWhere+`
		ORDER BY rm.id ASC
		LIMIT ?`, limit)
	if err != nil {
		return nil, fmt.Errorf("output acceptance pending: %w", err)
	}
	defer rows.Close()
	out := []PendingAcceptanceMember{}
	for rows.Next() {
		var p PendingAcceptanceMember
		if err := rows.Scan(&p.MemberID, &p.RouteID, &p.ChannelID, &p.ChannelName, &p.Model, &p.Attempts); err != nil {
			return nil, fmt.Errorf("output acceptance pending scan: %w", err)
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// PendingCount reports how many members are waiting for a sweep slot, so the
// console can tell "no verdict yet" apart from "queued and about to be tested".
// It shares Pending's filter so the number always matches what the sweep will
// actually pick up.
func (s *OutputAcceptanceStore) PendingCount() (int, error) {
	var n int
	err := s.db.QueryRow(`SELECT count(*)
		FROM route_members rm
		JOIN routes r ON r.id = rm.route_id
		JOIN channels c ON c.id = rm.channel_id
		LEFT JOIN member_output_acceptance a ON a.member_id = rm.id
		WHERE ` + pendingAcceptanceWhere).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("output acceptance pending count: %w", err)
	}
	return n, nil
}

// pendingAcceptanceWhere is the shared filter for "members the sweep still
// owes a run": an empty/missing verdict, or a transient failure whose backoff
// deadline has passed, limited to live members on concrete (non-wildcard)
// models.
const pendingAcceptanceWhere = `(a.member_id IS NULL
		       OR (trim(a.next_retry_at) <> ''
		           AND julianday(a.next_retry_at) <= julianday('now')))
		  AND rm.enabled = 1
		  AND r.enabled = 1
		  AND trim(r.model_pattern) <> ''
		  AND instr(r.model_pattern, '*') = 0
		  AND instr(r.model_pattern, '?') = 0
		  AND COALESCE(c.probe_disabled, 0) = 0
		  AND c.status = 'enabled'
		  AND (rm.cooldown_until IS NULL OR trim(rm.cooldown_until) = ''
		       OR julianday(rm.cooldown_until) <= julianday('now'))`
