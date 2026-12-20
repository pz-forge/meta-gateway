package store

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"time"
)

const (
	// Snapshots for a model with many candidate route members are ~80-150KB
	// of highly repetitive JSON (the same channel metadata appears once per
	// candidate). Gzipping keeps the audit data intact while shrinking each
	// row by roughly an order of magnitude.
	decisionSnapshotCompressMinBytes = 1024
	gzipMagic0                       = 0x1f
	gzipMagic1                       = 0x8b
)

// encodeSnapshotPayload compresses snapshots above the threshold. Incompressible
// payloads are stored verbatim so the reader's magic-byte check always works.
func encodeSnapshotPayload(payload []byte) []byte {
	if len(payload) < decisionSnapshotCompressMinBytes {
		return payload
	}
	var buf bytes.Buffer
	zw, err := gzip.NewWriterLevel(&buf, gzip.BestSpeed)
	if err != nil {
		return payload
	}
	if _, err := zw.Write(payload); err != nil {
		_ = zw.Close()
		return payload
	}
	if err := zw.Close(); err != nil || buf.Len() >= len(payload) {
		return payload
	}
	return buf.Bytes()
}

// decodeSnapshotPayload transparently decompresses gzipped rows; legacy rows
// (plain JSON) are returned as-is. A corrupt compressed row falls back to the
// raw bytes so the audit endpoint never fails to open old snapshots.
func decodeSnapshotPayload(raw []byte) []byte {
	if len(raw) < 2 || raw[0] != gzipMagic0 || raw[1] != gzipMagic1 {
		return raw
	}
	zr, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		return raw
	}
	defer zr.Close()
	decoded, err := io.ReadAll(zr)
	if err != nil {
		return raw
	}
	return decoded
}

// DecisionSnapshot is one routing decision persisted for audit: the full
// explanation (candidates, scores, reasons, sticky/stable-first state) plus
// the serving channel that was selected. One row per failover attempt;
// Attempt matches the proxy_logs row it produced (0 for legacy rows).
type DecisionSnapshot struct {
	ID                int64           `json:"id"`
	RequestID         string          `json:"request_id"`
	Model             string          `json:"model"`
	RouteID           int64           `json:"route_id"`
	SelectedChannelID int64           `json:"selected_channel_id"`
	Attempt           int             `json:"attempt"`
	Payload           json.RawMessage `json:"payload"`
	CreatedAt         time.Time       `json:"created_at"`
}

// InsertDecisionSnapshot stores one routing decision. payload must be the
// serialized routing explanation; large payloads are stored gzip-compressed
// and decompressed transparently by the readers.
func (s *DB) InsertDecisionSnapshot(requestID, model string, routeID, selectedChannelID int64, attempt int, payload []byte, at time.Time) error {
	if requestID == "" {
		return nil
	}
	_, err := s.Exec(
		`INSERT INTO decision_snapshots (request_id, model, route_id, selected_channel_id, attempt, payload, created_at, slim) VALUES (?, ?, ?, ?, ?, ?, ?, 1)`,
		requestID, model, routeID, selectedChannelID, attempt, encodeSnapshotPayload(payload), at.UTC().Format(time.RFC3339Nano),
	)
	if err != nil {
		return fmt.Errorf("decision snapshot insert: %w", err)
	}
	return nil
}

const snapshotColumns = `id, request_id, model, route_id, selected_channel_id, attempt, payload, created_at`

func scanSnapshot(row interface{ Scan(...any) error }) (*DecisionSnapshot, error) {
	var snap DecisionSnapshot
	var payload []byte
	var created string
	if err := row.Scan(&snap.ID, &snap.RequestID, &snap.Model, &snap.RouteID, &snap.SelectedChannelID, &snap.Attempt, &payload, &created); err != nil {
		return nil, err
	}
	snap.Payload = json.RawMessage(decodeSnapshotPayload(payload))
	if t, err := time.Parse(time.RFC3339Nano, created); err == nil {
		snap.CreatedAt = t
	}
	return &snap, nil
}

// LatestDecisionSnapshot returns the most recent snapshot for a request id.
func (s *DB) LatestDecisionSnapshot(requestID string) (*DecisionSnapshot, error) {
	if requestID == "" {
		return nil, nil
	}
	snap, err := scanSnapshot(s.QueryRow(
		`SELECT `+snapshotColumns+` FROM decision_snapshots WHERE request_id = ? ORDER BY id DESC LIMIT 1`,
		requestID,
	))
	if err != nil {
		return nil, nil // no snapshot for this request
	}
	return snap, nil
}

// DecisionSnapshotForAttempt returns the snapshot written for one attempt of
// a request. Legacy rows (attempt 0) never match so callers can fall back to
// LatestDecisionSnapshot.
func (s *DB) DecisionSnapshotForAttempt(requestID string, attempt int) (*DecisionSnapshot, error) {
	if requestID == "" || attempt <= 0 {
		return nil, nil
	}
	snap, err := scanSnapshot(s.QueryRow(
		`SELECT `+snapshotColumns+` FROM decision_snapshots WHERE request_id = ? AND attempt = ? ORDER BY id DESC LIMIT 1`,
		requestID, attempt,
	))
	if err != nil {
		return nil, nil
	}
	return snap, nil
}

// CompressLegacyDecisionSnapshots rewrites existing plain-JSON snapshot rows
// above the compression threshold in place. Rows written before transparent
// compression existed can be tens of megabytes per day; gzipping them frees
// pages for the maintenance VACUUM to reclaim. The pass is idempotent: rows
// that already start with the gzip magic are skipped.
func (s *DB) CompressLegacyDecisionSnapshots() (int64, error) {
	rows, err := s.Query(
		`SELECT id, payload FROM decision_snapshots WHERE LENGTH(payload) >= ? AND substr(payload, 1, 2) <> x'1f8b'`,
		decisionSnapshotCompressMinBytes,
	)
	if err != nil {
		return 0, fmt.Errorf("legacy snapshot scan: %w", err)
	}
	type pending struct {
		id      int64
		payload []byte
	}
	var updates []pending
	for rows.Next() {
		var id int64
		var raw []byte
		if err := rows.Scan(&id, &raw); err != nil {
			rows.Close()
			return 0, fmt.Errorf("legacy snapshot scan row: %w", err)
		}
		if len(raw) >= 2 && raw[0] == gzipMagic0 && raw[1] == gzipMagic1 {
			continue
		}
		compressed := encodeSnapshotPayload(raw)
		if len(compressed) >= len(raw) {
			continue
		}
		updates = append(updates, pending{id: id, payload: compressed})
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("legacy snapshot scan: %w", err)
	}
	if len(updates) == 0 {
		return 0, nil
	}
	tx, err := s.Begin()
	if err != nil {
		return 0, fmt.Errorf("legacy snapshot compress begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	for _, u := range updates {
		if _, err := tx.Exec(`UPDATE decision_snapshots SET payload = ? WHERE id = ?`, u.payload, u.id); err != nil {
			return 0, fmt.Errorf("legacy snapshot compress %d: %w", u.id, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("legacy snapshot compress commit: %w", err)
	}
	return int64(len(updates)), nil
}

// slimSnapshotDecision mirrors the compact candidate projection written by the
// proxy layer since v4.20.0: channel full metadata and route members are
// dropped, keeping only what the audit UI renders.
type slimSnapshotDecision struct {
	UpstreamModel string `json:"upstream_model,omitempty"`
	MemberID      int64  `json:"member_id,omitempty"`
	Channel       struct {
		ID   int64  `json:"id"`
		Name string `json:"name"`
	} `json:"channel"`
}

type slimSnapshotEvaluation struct {
	Candidate slimSnapshotDecision `json:"candidate"`
	Eligible  bool                 `json:"eligible"`
	Reasons   []string             `json:"reasons"`
	Score     float64              `json:"score,omitempty"`
}

// slimLegacySnapshotPayload projects one legacy (full-channel) snapshot JSON
// document onto the compact shape. It reports false when the document is
// already compact or cannot be parsed, so the caller leaves the row untouched.
func slimLegacySnapshotPayload(payload []byte) ([]byte, bool) {
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(payload, &doc); err != nil {
		return nil, false
	}
	rawCandidates, ok := doc["candidates"]
	if !ok {
		return nil, false
	}
	var legacy []struct {
		Candidate struct {
			UpstreamModel string          `json:"upstream_model"`
			MemberID      int64           `json:"member_id"`
			Member        json.RawMessage `json:"member"`
			Channel       json.RawMessage `json:"channel"`
		} `json:"candidate"`
		Eligible bool            `json:"eligible"`
		Reasons  json.RawMessage `json:"reasons"`
		Score    float64         `json:"score"`
	}
	if err := json.Unmarshal(rawCandidates, &legacy); err != nil {
		return nil, false
	}
	slim := make([]slimSnapshotEvaluation, 0, len(legacy))
	changed := false
	for _, ev := range legacy {
		memberID := ev.Candidate.MemberID
		if len(ev.Candidate.Member) > 0 && string(ev.Candidate.Member) != "null" {
			changed = true
			var member struct {
				ID int64 `json:"id"`
			}
			if err := json.Unmarshal(ev.Candidate.Member, &member); err == nil {
				memberID = member.ID
			}
		}
		item := slimSnapshotEvaluation{
			Eligible: ev.Eligible,
			Reasons:  []string{},
			Score:    ev.Score,
		}
		item.Candidate.UpstreamModel = ev.Candidate.UpstreamModel
		item.Candidate.MemberID = memberID
		if len(ev.Candidate.Channel) > 0 && string(ev.Candidate.Channel) != "null" {
			var ch struct {
				ID   int64  `json:"id"`
				Name string `json:"name"`
			}
			if err := json.Unmarshal(ev.Candidate.Channel, &ch); err == nil {
				item.Candidate.Channel.ID = ch.ID
				item.Candidate.Channel.Name = ch.Name
			}
		}
		if len(ev.Reasons) > 0 && string(ev.Reasons) != "null" {
			_ = json.Unmarshal(ev.Reasons, &item.Reasons)
		}
		slim = append(slim, item)
	}
	if !changed {
		return nil, false
	}
	rawSlim, err := json.Marshal(slim)
	if err != nil {
		return nil, false
	}
	doc["candidates"] = rawSlim
	out, err := json.Marshal(doc)
	if err != nil {
		return nil, false
	}
	return out, true
}

// SlimLegacyDecisionSnapshots rewrites snapshot rows written before the slim
// candidate projection existed: gzipped legacy payloads are decoded, the
// per-candidate channel/member metadata is projected, and the result is
// recompressed in place. The `slim` marker (migration 167) keeps this pass
// proportional to the backlog: new snapshots are inserted with slim = 1 and
// every scanned legacy row is marked, so the hourly GC does not decode the
// whole history again.
func (s *DB) SlimLegacyDecisionSnapshots() (int64, error) {
	rows, err := s.Query(`SELECT id, payload FROM decision_snapshots WHERE slim = 0`)
	if err != nil {
		return 0, fmt.Errorf("legacy snapshot slim scan: %w", err)
	}
	type update struct {
		id      int64
		payload []byte // nil means: mark slim without rewriting the payload
	}
	var updates []update
	var rewritten int64
	for rows.Next() {
		var id int64
		var raw []byte
		if err := rows.Scan(&id, &raw); err != nil {
			rows.Close()
			return 0, fmt.Errorf("legacy snapshot slim scan row: %w", err)
		}
		decoded := decodeSnapshotPayload(raw)
		slim, ok := slimLegacySnapshotPayload(decoded)
		if !ok {
			// Cannot be slimmed (already compact or unparseable); mark it so it
			// is not decoded again on every GC pass.
			updates = append(updates, update{id: id})
			continue
		}
		encoded := encodeSnapshotPayload(slim)
		if len(encoded) >= len(raw) {
			updates = append(updates, update{id: id})
			continue
		}
		updates = append(updates, update{id: id, payload: encoded})
		rewritten++
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("legacy snapshot slim scan: %w", err)
	}
	if len(updates) == 0 {
		return 0, nil
	}
	tx, err := s.Begin()
	if err != nil {
		return 0, fmt.Errorf("legacy snapshot slim begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	for _, u := range updates {
		var err error
		if u.payload == nil {
			_, err = tx.Exec(`UPDATE decision_snapshots SET slim = 1 WHERE id = ?`, u.id)
		} else {
			_, err = tx.Exec(`UPDATE decision_snapshots SET payload = ?, slim = 1 WHERE id = ?`, u.payload, u.id)
		}
		if err != nil {
			return 0, fmt.Errorf("legacy snapshot slim %d: %w", u.id, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("legacy snapshot slim commit: %w", err)
	}
	return rewritten, nil
}

// PruneDecisionSnapshots deletes snapshots older than retentionDays.
func (s *DB) PruneDecisionSnapshots(retentionDays int) (int, error) {
	if retentionDays <= 0 {
		return 0, nil
	}
	before := time.Now().UTC().Add(-time.Duration(retentionDays) * 24 * time.Hour).Format(time.RFC3339Nano)
	res, err := s.Exec(`DELETE FROM decision_snapshots WHERE created_at < ?`, before)
	if err != nil {
		return 0, fmt.Errorf("decision snapshot prune: %w", err)
	}
	n, _ := res.RowsAffected()
	return int(n), nil
}
