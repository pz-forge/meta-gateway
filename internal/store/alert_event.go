package store

import (
	"fmt"
	"strings"
	"time"
)

// AlertEvent is one fired alert rule evaluation persisted for the console's
// recent-alerts view and for restoring cooldown state across restarts.
type AlertEvent struct {
	ID            int64     `json:"id"`
	RuleID        int64     `json:"rule_id"`
	RuleName      string    `json:"rule_name"`
	Metric        string    `json:"metric"`
	Operator      string    `json:"operator"`
	Value         float64   `json:"value"`
	Threshold     float64   `json:"threshold"`
	Level         string    `json:"level"`
	Message       string    `json:"message"`
	FiredAt       time.Time `json:"fired_at"`
	Delivered     bool      `json:"delivered"`
	DeliveryError string    `json:"delivery_error,omitempty"`
}

const alertEventRetentionDays = 90

// InsertAlertEvent stores a fired alert and opportunistically prunes events
// older than the retention window (events are rare, so a prune per insert is
// cheap and keeps the table bounded without a dedicated maintenance hook).
func (s *DB) InsertAlertEvent(ev *AlertEvent) error {
	if ev == nil {
		return nil
	}
	if ev.FiredAt.IsZero() {
		ev.FiredAt = time.Now().UTC()
	}
	delivered := 0
	if ev.Delivered {
		delivered = 1
	}
	res, err := s.Exec(`INSERT INTO alert_events
		(rule_id, rule_name, metric, operator, value, threshold, level, message, fired_at, delivered, delivery_error)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		ev.RuleID, ev.RuleName, ev.Metric, ev.Operator, ev.Value, ev.Threshold, ev.Level,
		ev.Message, ev.FiredAt.UTC().Format(time.RFC3339Nano), delivered, ev.DeliveryError)
	if err != nil {
		return err
	}
	if id, err := res.LastInsertId(); err == nil {
		ev.ID = id
	}
	cutoff := time.Now().UTC().AddDate(0, 0, -alertEventRetentionDays).Format(time.RFC3339Nano)
	_, _ = s.Exec(`DELETE FROM alert_events WHERE fired_at < ?`, cutoff)
	return nil
}

// ListAlertEvents returns the most recent fired alerts, newest first. When
// ruleID > 0 the result is filtered to that rule.
func (s *DB) ListAlertEvents(limit int, ruleID int64) ([]AlertEvent, error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	query := `SELECT id, rule_id, rule_name, metric, operator, value, threshold, level, message, fired_at, delivered, delivery_error
		FROM alert_events`
	var args []any
	if ruleID > 0 {
		query += ` WHERE rule_id = ?`
		args = append(args, ruleID)
	}
	query += ` ORDER BY id DESC LIMIT ?`
	args = append(args, limit)
	rows, err := s.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	events := make([]AlertEvent, 0, limit)
	for rows.Next() {
		var ev AlertEvent
		var fired string
		var delivered int
		if err := rows.Scan(&ev.ID, &ev.RuleID, &ev.RuleName, &ev.Metric, &ev.Operator, &ev.Value,
			&ev.Threshold, &ev.Level, &ev.Message, &fired, &delivered, &ev.DeliveryError); err != nil {
			return nil, err
		}
		ev.FiredAt = parseAlertEventTime(fired)
		ev.Delivered = delivered != 0
		events = append(events, ev)
	}
	return events, rows.Err()
}

// UndeliveredAlert is one alert that fired but never reached the notifier.
type UndeliveredAlert struct {
	RuleName      string
	DeliveryError string
}

// AlertDeliveryHealth reports how many alerts fired in a window and how many of
// them the notifier could not deliver.
type AlertDeliveryHealth struct {
	Fired       int
	Undelivered int
	Recent      []UndeliveredAlert
}

// AlertDeliveryHealthSince counts the alert events fired since the given time and
// lists the undelivered ones, newest first.
//
// Why this needs a number of its own: a webhook that fails only part of the day
// (Telegram 429/5xx/timeouts, a proxy restart) drops those alerts silently. The
// only record is alert_events.delivered=0 + delivery_error, which the console's
// alert list shows and nobody opens daily. "no_notifier" is deliberately not
// counted: that is a not-yet-configured deployment, not a failed delivery, and
// the caller has no notifier to warn with anyway.
func (s *DB) AlertDeliveryHealthSince(since time.Time, sample int) (AlertDeliveryHealth, error) {
	var h AlertDeliveryHealth
	if sample <= 0 {
		sample = 20
	}
	if sample > 100 {
		sample = 100
	}
	const undeliveredPredicate = `delivered = 0 AND COALESCE(delivery_error, '') <> 'no_notifier'`
	if err := s.QueryRow(
		`SELECT COUNT(*),
		        COALESCE(SUM(CASE WHEN `+undeliveredPredicate+` THEN 1 ELSE 0 END), 0)
		 FROM alert_events WHERE julianday(fired_at) >= julianday(?)`,
		sqliteUTC(since),
	).Scan(&h.Fired, &h.Undelivered); err != nil {
		return h, fmt.Errorf("alert delivery health: %w", err)
	}
	if h.Undelivered == 0 {
		return h, nil
	}
	rows, err := s.Query(
		`SELECT rule_name, COALESCE(delivery_error, '')
		 FROM alert_events
		 WHERE `+undeliveredPredicate+` AND julianday(fired_at) >= julianday(?)
		 ORDER BY id DESC LIMIT ?`,
		sqliteUTC(since), sample,
	)
	if err != nil {
		return h, fmt.Errorf("alert delivery health samples: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var a UndeliveredAlert
		if err := rows.Scan(&a.RuleName, &a.DeliveryError); err != nil {
			return h, fmt.Errorf("alert delivery health sample scan: %w", err)
		}
		h.Recent = append(h.Recent, a)
	}
	return h, rows.Err()
}

// LatestAlertEventTimes returns the most recent fired_at per rule, used to
// restore per-rule cooldown after a restart.
func (s *DB) LatestAlertEventTimes() (map[int64]time.Time, error) {
	rows, err := s.Query(`SELECT rule_id, MAX(fired_at) FROM alert_events GROUP BY rule_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[int64]time.Time)
	for rows.Next() {
		var ruleID int64
		var fired string
		if err := rows.Scan(&ruleID, &fired); err != nil {
			return nil, err
		}
		if t := parseAlertEventTime(fired); !t.IsZero() {
			out[ruleID] = t
		}
	}
	return out, rows.Err()
}

// LatestAlertEvents returns the most recent event per rule (by insert order),
// used to suppress repeat notifications when an alert's content is unchanged.
func (s *DB) LatestAlertEvents() (map[int64]AlertEvent, error) {
	rows, err := s.Query(`SELECT id, rule_id, rule_name, metric, operator, value, threshold, level, message, fired_at, delivered, delivery_error
		FROM alert_events ORDER BY id DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[int64]AlertEvent)
	for rows.Next() {
		var ev AlertEvent
		var fired string
		var delivered int
		if err := rows.Scan(&ev.ID, &ev.RuleID, &ev.RuleName, &ev.Metric, &ev.Operator, &ev.Value,
			&ev.Threshold, &ev.Level, &ev.Message, &fired, &delivered, &ev.DeliveryError); err != nil {
			return nil, err
		}
		ev.FiredAt = parseAlertEventTime(fired)
		ev.Delivered = delivered != 0
		if _, seen := out[ev.RuleID]; !seen {
			out[ev.RuleID] = ev
		}
	}
	return out, rows.Err()
}

func parseAlertEventTime(raw string) time.Time {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02 15:04:05"} {
		if t, err := time.Parse(layout, raw); err == nil {
			return t.UTC()
		}
	}
	// MAX() on mixed formats could yield something odd; leave zero so callers
	// treat the rule as never fired instead of failing the whole query.
	return time.Time{}
}
