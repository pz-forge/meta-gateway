package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"regexp"

	"github.com/lan/meta-gateway/internal/domain"
)

// aggregateAutoMatcher is one aggregate's compiled auto_pattern.
type aggregateAutoMatcher struct {
	routeID int64
	re      *regexp.Regexp
}

// sqlQueryer is the query surface shared by *sql.DB and *sql.Tx so the same
// auto-attach pass can run inside the discovery transaction and from the
// aggregate save path.
type sqlQueryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// loadAggregateAutoMatchers reads every aggregate with a non-empty pattern.
// A malformed pattern (only reachable via hand-edited rows — writes validate)
// is skipped rather than failing the whole sweep.
func loadAggregateAutoMatchers(ctx context.Context, q sqlQueryer) ([]aggregateAutoMatcher, error) {
	// JOIN routes: an aggregate whose route was deleted from the plain route
	// editor is shown as broken in the console, and must not fail discovery
	// with a foreign-key error when a matching model shows up.
	rows, err := q.QueryContext(ctx, `SELECT a.route_id, a.auto_pattern FROM model_aggregates a
		JOIN routes r ON r.id = a.route_id
		WHERE a.auto_pattern <> '' ORDER BY a.id`)
	if err != nil {
		return nil, fmt.Errorf("aggregate auto: list patterns: %w", err)
	}
	defer rows.Close()
	var out []aggregateAutoMatcher
	for rows.Next() {
		var routeID int64
		var pattern string
		if err := rows.Scan(&routeID, &pattern); err != nil {
			return nil, fmt.Errorf("aggregate auto: scan pattern: %w", err)
		}
		re, err := regexp.Compile(pattern)
		if err != nil {
			continue
		}
		out = append(out, aggregateAutoMatcher{routeID: routeID, re: re})
	}
	return out, rows.Err()
}

// aggregateEffectiveModelSQL is the SQL expression for the upstream model a
// member actually forwards: its own {"real": …} mapping, else the route-level
// mapping when the member has no mapping of its own, else the route's literal
// model pattern. Mirrors the expression member_stats.go uses.
func aggregateEffectiveModelSQL(member, route string) string {
	return `CASE
		WHEN json_valid(` + member + `.mapping_json) AND COALESCE(json_extract(` + member + `.mapping_json, '$.real'), '') <> '' THEN json_extract(` + member + `.mapping_json, '$.real')
		WHEN TRIM(COALESCE(` + member + `.mapping_json, '')) = '' AND json_valid(` + route + `.mapping_json) AND COALESCE(json_extract(` + route + `.mapping_json, '$.real'), '') <> '' THEN json_extract(` + route + `.mapping_json, '$.real')
		ELSE ` + route + `.model_pattern END`
}

// ensureAggregateAutoMember attaches model to routeID for channelID unless the
// channel already has a member forwarding that effective upstream model (any
// mapping spelling, or an empty member mapping inheriting a route mapping) or
// the operator removed this exact (route, channel, model) earlier (tombstone).
// It never touches an existing member — the enabled flag stays the operator's
// call. The INSERT ... WHERE NOT EXISTS keeps two concurrent passes from adding
// the same mapping twice. Returns true when a member was inserted.
func ensureAggregateAutoMember(ctx context.Context, q sqlQueryer, routeID, channelID int64, model string) (bool, error) {
	encoded, err := json.Marshal(map[string]string{"real": model})
	if err != nil {
		return false, err
	}
	mapping := string(encoded)
	effective := aggregateEffectiveModelSQL("rm", "r")
	res, err := q.ExecContext(ctx, `INSERT INTO route_members (route_id, channel_id, priority, weight, enabled, auto, manual_override, mapping_json, group_name)
		SELECT ?, ?, 0, 100, 1, 1, 0, ?, ?
		WHERE NOT EXISTS (
			SELECT 1 FROM route_members rm JOIN routes r ON r.id = rm.route_id
			WHERE rm.route_id = ? AND rm.channel_id = ? AND `+effective+` = ?
		)
		AND NOT EXISTS (
			SELECT 1 FROM aggregate_auto_skips s
			WHERE s.route_id = ? AND s.channel_id = ? AND s.model = ?
		)`,
		routeID, channelID, mapping, domain.DefaultRouteGroup,
		routeID, channelID, model,
		routeID, channelID, model)
	if err != nil {
		return false, fmt.Errorf("aggregate auto: attach member: %w", err)
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// recordAggregateAutoSkipForMember records a tombstone when memberID belongs to
// an aggregate route, so removing that member is not undone by the next
// discovery reconcile or pattern re-apply. Runs before the member row goes
// away (the SELECT needs it). Members without a resolvable upstream model are
// left alone.
func recordAggregateAutoSkipForMember(ex sqlExecutor, memberID int64) error {
	effective := aggregateEffectiveModelSQL("rm", "r")
	if _, err := ex.Exec(`INSERT OR IGNORE INTO aggregate_auto_skips (route_id, channel_id, model)
		SELECT rm.route_id, rm.channel_id, `+effective+`
		FROM route_members rm
		JOIN model_aggregates a ON a.route_id = rm.route_id
		JOIN routes r ON r.id = rm.route_id
		WHERE rm.id = ? AND TRIM(COALESCE(`+effective+`, '')) <> ''`, memberID); err != nil {
		return fmt.Errorf("aggregate auto: record skip: %w", err)
	}
	return nil
}

// ResetAggregateAutoSkips clears the manual-removal tombstones for one
// aggregate route. Saving a pattern is a fresh intent: models the operator
// removed before are eligible for auto-collect again.
func (db *DB) ResetAggregateAutoSkips(routeID int64) error {
	if routeID <= 0 {
		return nil
	}
	if _, err := db.ExecContext(context.Background(), `DELETE FROM aggregate_auto_skips WHERE route_id = ?`, routeID); err != nil {
		return fmt.Errorf("aggregate auto: reset skips: %w", err)
	}
	return nil
}

// attachAggregateAutoMembers runs every aggregate's auto_pattern over one
// channel's freshly discovered models. Called from the discovery reconcile
// transaction, so a newly discovered same-family model joins the aggregate the
// moment its channel is synced. Returns the number of members added.
func attachAggregateAutoMembers(ctx context.Context, q sqlQueryer, channelID int64, models []string) (int, error) {
	matchers, err := loadAggregateAutoMatchers(ctx, q)
	if err != nil || len(matchers) == 0 {
		return 0, err
	}
	added := 0
	for _, m := range matchers {
		for _, model := range models {
			if !m.re.MatchString(model) {
				continue
			}
			ok, err := ensureAggregateAutoMember(ctx, q, m.routeID, channelID, model)
			if err != nil {
				return added, err
			}
			if ok {
				added++
			}
		}
	}
	return added, nil
}

// ApplyAggregateAutoPattern applies one aggregate's pattern to the current
// discovered snapshot: every available model on an auto-synced, enabled channel
// that matches gets a member on the aggregate route. Called right after a
// pattern is saved so the operator sees the effect without waiting for the next
// discovery pass. Returns the number of members added.
func (db *DB) ApplyAggregateAutoPattern(ctx context.Context, aggID int64) (int, error) {
	var routeID int64
	var pattern string
	err := db.QueryRowContext(ctx, `SELECT COALESCE(route_id,0), auto_pattern FROM model_aggregates WHERE id = ?`, aggID).Scan(&routeID, &pattern)
	if err == sql.ErrNoRows {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("aggregate auto: load pattern: %w", err)
	}
	if routeID <= 0 || pattern == "" {
		return 0, nil
	}
	re, err := regexp.Compile(pattern)
	if err != nil {
		return 0, fmt.Errorf("aggregate auto: invalid pattern: %w", err)
	}
	var routeExists int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM routes WHERE id = ?`, routeID).Scan(&routeExists); err != nil {
		return 0, fmt.Errorf("aggregate auto: check route: %w", err)
	}
	if routeExists == 0 {
		return 0, fmt.Errorf("aggregate auto: route %d no longer exists", routeID)
	}
	rows, err := db.QueryContext(ctx, `SELECT dm.channel_id, dm.model_name FROM discovered_models dm
		JOIN channels c ON c.id = dm.channel_id AND c.status = 'enabled' AND c.model_sync_mode = 'auto'
		WHERE dm.available = 1 ORDER BY dm.channel_id, dm.model_name`)
	if err != nil {
		return 0, fmt.Errorf("aggregate auto: list discovered models: %w", err)
	}
	type pair struct {
		channelID int64
		model     string
	}
	var pairs []pair
	for rows.Next() {
		var p pair
		if err := rows.Scan(&p.channelID, &p.model); err != nil {
			rows.Close()
			return 0, fmt.Errorf("aggregate auto: scan discovered model: %w", err)
		}
		pairs = append(pairs, p)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, err
	}
	rows.Close()
	added := 0
	for _, p := range pairs {
		if !re.MatchString(p.model) {
			continue
		}
		ok, err := ensureAggregateAutoMember(ctx, db, routeID, p.channelID, p.model)
		if err != nil {
			return added, err
		}
		if ok {
			added++
		}
	}
	return added, nil
}
