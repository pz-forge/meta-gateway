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
		`INSERT INTO decision_snapshots (request_id, model, route_id, selected_channel_id, attempt, payload, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)`,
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
