package maintenance

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/lan/meta-gateway/internal/store"
)

// BalanceAccount is the account-service surface the daily sweep needs; the
// concrete *account.Service satisfies it structurally.
type BalanceAccount interface {
	RecordBalanceHistory(ctx context.Context) (int, error)
	BalanceHistory(ctx context.Context, days int) ([]store.BalanceHistoryPoint, error)
	PruneBalanceHistory(ctx context.Context, retentionDays int) (int, error)
}

// BalanceSweeper records each channel's balance once a day (plus a first
// snapshot shortly after boot when the table is empty) so the dashboard
// trend chart has data without waiting 24h, and prunes expired rows from
// the balance-history, decision-snapshot and health-history tables on the
// same cadence.
type BalanceSweeper struct {
	account                   BalanceAccount
	db                        *store.DB
	balanceRetentionDays      int
	decisionRetentionDays     int
	healthRetentionDays       int
	modelChangeRetentionDays  int
	modelChangeAutoIgnoreDays int
	modelChangeStaleDays      int
	jobRunRetentionDays       int
	healthOKRetentionDays     int
	proxyLogRetentionDays     int
	siteProbeRetentionDays    int
	modelBlockRetentionDays   int
	probeRetentionDays        int
	unifyBatchRetentionDays   int
	auditCleanup              func() (int64, error)
	logger                    *slog.Logger

	lifecycleMu sync.Mutex
	started     bool
	stopped     bool
	ctx         context.Context
	cancel      context.CancelFunc
	done        chan struct{}
}

// RetentionConfig controls the daily maintenance pruning windows. A value of
// zero disables that particular pruner; negative values select the default.
type RetentionConfig struct {
	BalanceHistoryDays   int
	DecisionSnapshotDays int
	HealthHistoryDays    int
	// HealthHistoryOKDays bounds successful probe rows separately from the
	// overall health window; failures keep HealthHistoryDays (0 disables).
	HealthHistoryOKDays int
	// ModelChangeDays bounds finished model_changes rows (0 disables).
	ModelChangeDays int
	// ModelChangeAutoIgnoreDays auto-ignores pending removals with no route
	// impact after that many days (0 = off — the operator decides).
	ModelChangeAutoIgnoreDays int
	// ModelChangeStaleDays auto-ignores any pending removed model change older
	// than that many days (0 disables), even when it affects routes.
	ModelChangeStaleDays int
	// JobRunDays bounds persisted background job run rows (0 disables).
	JobRunDays int
	// ProxyLogDays bounds proxy_logs rows and captured bodies (0 disables).
	ProxyLogDays int
	// SiteProbeDays bounds the external site-probe rounds and their samples.
	// This is the highest-volume pruner: one row per monitored model per site
	// per round (every 15 minutes), so a mid-sized install writes hundreds of
	// rows on each pass.
	SiteProbeDays int
	// ModelBlockDays bounds channel_model_blocks rows. A block is a reaction
	// to one upstream 404; without an expiry a transient failure would mute
	// that channel×model forever.
	ModelBlockDays int
	// ProbeDays bounds finished probe tasks, their results and stale
	// model_health rows.
	ProbeDays int
	// UnifyBatchDays bounds already-undone model-unify batches and their
	// snapshots. Active batches are kept so undo keeps working.
	UnifyBatchDays int
	// AuditCleanup runs the audit-event retention (configured at runtime by
	// the audit handler). Nil skips it.
	AuditCleanup func() (int64, error)
}

const (
	DefaultBalanceHistoryRetentionDays   = 90
	DefaultDecisionSnapshotRetentionDays = 7
	DefaultHealthHistoryRetentionDays    = 90
	DefaultHealthHistoryOKRetentionDays  = 7
	DefaultProxyLogRetentionDays         = 90
	DefaultModelChangeRetentionDays      = 90
	// DefaultSiteProbeRetentionDays is a week: the verdict only needs the last
	// couple of rounds, and the model page shows recent readings rather than a
	// chart. Raise it deliberately before anyone builds a trend view on top.
	DefaultSiteProbeRetentionDays = 7
	// DefaultModelBlockRetentionDays keeps a blocked channel×model out of
	// routing for a week, then retries it once before re-blocking if the
	// upstream still rejects it.
	DefaultModelBlockRetentionDays = 7
	DefaultProbeRetentionDays      = 30
	DefaultUnifyBatchRetentionDays = 30
	DefaultJobRunRetentionDays     = 14
)

// NewBalanceSweeperWithRetention builds a sweep with independently configured
// retention windows. It is used by the application config path so a zero
// value can intentionally disable pruning.
func NewBalanceSweeperWithRetention(account BalanceAccount, db *store.DB, retention RetentionConfig, logger *slog.Logger) *BalanceSweeper {
	if retention.BalanceHistoryDays < 0 {
		retention.BalanceHistoryDays = DefaultBalanceHistoryRetentionDays
	}
	if retention.DecisionSnapshotDays < 0 {
		retention.DecisionSnapshotDays = DefaultDecisionSnapshotRetentionDays
	}
	if retention.HealthHistoryDays < 0 {
		retention.HealthHistoryDays = DefaultHealthHistoryRetentionDays
	}
	if retention.HealthHistoryOKDays < 0 {
		retention.HealthHistoryOKDays = DefaultHealthHistoryOKRetentionDays
	}
	if retention.ProxyLogDays < 0 {
		retention.ProxyLogDays = DefaultProxyLogRetentionDays
	}
	if retention.ModelChangeDays < 0 {
		retention.ModelChangeDays = DefaultModelChangeRetentionDays
	}
	if retention.SiteProbeDays < 0 {
		retention.SiteProbeDays = DefaultSiteProbeRetentionDays
	}
	if retention.ModelBlockDays < 0 {
		retention.ModelBlockDays = DefaultModelBlockRetentionDays
	}
	if retention.ProbeDays < 0 {
		retention.ProbeDays = DefaultProbeRetentionDays
	}
	if retention.UnifyBatchDays < 0 {
		retention.UnifyBatchDays = DefaultUnifyBatchRetentionDays
	}
	if retention.JobRunDays < 0 {
		retention.JobRunDays = DefaultJobRunRetentionDays
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &BalanceSweeper{
		account:                   account,
		db:                        db,
		balanceRetentionDays:      retention.BalanceHistoryDays,
		decisionRetentionDays:     retention.DecisionSnapshotDays,
		healthRetentionDays:       retention.HealthHistoryDays,
		modelChangeRetentionDays:  retention.ModelChangeDays,
		modelChangeAutoIgnoreDays: retention.ModelChangeAutoIgnoreDays,
		modelChangeStaleDays:      retention.ModelChangeStaleDays,
		jobRunRetentionDays:       retention.JobRunDays,
		healthOKRetentionDays:     retention.HealthHistoryOKDays,
		proxyLogRetentionDays:     retention.ProxyLogDays,
		siteProbeRetentionDays:    retention.SiteProbeDays,
		modelBlockRetentionDays:   retention.ModelBlockDays,
		probeRetentionDays:        retention.ProbeDays,
		unifyBatchRetentionDays:   retention.UnifyBatchDays,
		auditCleanup:              retention.AuditCleanup,
		logger:                    logger,
		done:                      make(chan struct{}),
	}
}

// Start launches the sweep loop; the first snapshot attempt happens ~30s
// after boot when there is no history yet, then once every 24h.
// balanceSweepInterval is the daily cadence for balance snapshots and the
// retention pruners.
const balanceSweepInterval = 24 * time.Hour

// sweepDueAt reports whether the boot pass should run the sweep right away.
// The 24h ticker starts over on every process start and this gateway is
// restarted often (auto-updates), so a ticker alone can be starved: once one
// sweep exists, a fresh boot skips the run and the next tick lands after the
// next restart, leaving the retention pruners idle for days. Compare against
// the persisted last run instead, and keep the original empty-history
// bootstrap so the balance chart still gets a point without waiting a day.
func (s *BalanceSweeper) sweepDueAt(ctx context.Context, now time.Time) bool {
	if s.account != nil {
		if points, err := s.account.BalanceHistory(ctx, 2); err == nil && len(points) == 0 {
			return true
		}
	}
	if s.db == nil {
		return false
	}
	last, err := s.db.LatestJobRun("balance_sweep")
	if err != nil || last == nil {
		return true
	}
	started, err := time.Parse("2006-01-02 15:04:05", last.StartedAt)
	if err != nil {
		return true
	}
	return now.Sub(started) >= balanceSweepInterval
}

func (s *BalanceSweeper) Start() {
	s.lifecycleMu.Lock()
	if s.started || s.stopped {
		s.lifecycleMu.Unlock()
		return
	}
	s.started = true
	s.ctx, s.cancel = context.WithCancel(context.Background())
	ctx := s.ctx
	s.lifecycleMu.Unlock()
	go func() {
		defer close(s.done)
		ticker := time.NewTicker(balanceSweepInterval)
		defer ticker.Stop()
		if s.account == nil || s.db == nil {
			return
		}
		first := time.NewTimer(30 * time.Second)
		defer first.Stop()
		select {
		case <-ctx.Done():
			return
		case <-first.C:
		}
		if s.sweepDueAt(ctx, time.Now()) {
			s.run(ctx)
		}
		for {
			select {
			case <-ticker.C:
				s.run(ctx)
			case <-ctx.Done():
				return
			}
		}
	}()
}

// Stop terminates the sweep loop and waits for it to exit. Safe to call once.
func (s *BalanceSweeper) Stop() {
	s.lifecycleMu.Lock()
	if !s.started {
		s.stopped = true
		s.lifecycleMu.Unlock()
		return
	}
	if !s.stopped {
		s.stopped = true
		s.cancel()
	}
	done := s.done
	s.lifecycleMu.Unlock()
	<-done
}

func (s *BalanceSweeper) run(parent context.Context) {
	started := time.Now()
	err := s.runOnce(parent)
	_ = s.db.RecordJobRun("balance_sweep", started, time.Since(started), err, nil)
}

func (s *BalanceSweeper) runOnce(parent context.Context) error {
	ctx, cancel := context.WithTimeout(parent, 3*time.Minute)
	defer cancel()
	if n, err := s.account.RecordBalanceHistory(ctx); err != nil {
		s.logger.Warn("balance history snapshot failed", "error", err)
	} else if n > 0 {
		s.logger.Info("balance history snapshot", "channels", n)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.balanceRetentionDays > 0 {
		if _, err := s.account.PruneBalanceHistory(ctx, s.balanceRetentionDays); err != nil {
			s.logger.Warn("balance history prune failed", "error", err)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.decisionRetentionDays > 0 {
		if _, err := s.db.PruneDecisionSnapshots(s.decisionRetentionDays); err != nil {
			s.logger.Warn("decision snapshot prune failed", "error", err)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.healthRetentionDays > 0 {
		if err := s.db.PruneRouteOutcomes(s.healthRetentionDays); err != nil {
			s.logger.Warn("availability outcomes prune failed", "error", err)
		}
		if _, err := s.db.HealthHistory.Prune(time.Now().AddDate(0, 0, -s.healthRetentionDays)); err != nil {
			s.logger.Warn("health history prune failed", "error", err)
		}
	}
	if s.healthOKRetentionDays > 0 {
		if deleted, err := s.db.HealthHistory.PruneOK(time.Now().AddDate(0, 0, -s.healthOKRetentionDays)); err != nil {
			s.logger.Warn("health history ok prune failed", "error", err)
		} else if deleted > 0 {
			s.logger.Info("health history ok samples pruned", "deleted", deleted, "retention_days", s.healthOKRetentionDays)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.proxyLogRetentionDays > 0 {
		if deleted, err := s.db.PruneProxyLogs(s.proxyLogRetentionDays); err != nil {
			s.logger.Warn("proxy log prune failed", "error", err)
		} else if deleted > 0 {
			s.logger.Info("proxy logs pruned", "deleted", deleted, "retention_days", s.proxyLogRetentionDays)
		}
	}
	if s.modelChangeRetentionDays > 0 {
		if _, err := s.db.PruneModelChanges(s.modelChangeRetentionDays); err != nil {
			s.logger.Warn("model change prune failed", "error", err)
		}
	}
	if s.modelChangeAutoIgnoreDays > 0 {
		if _, err := s.db.AutoIgnoreHarmlessModelChanges(s.modelChangeAutoIgnoreDays); err != nil {
			s.logger.Warn("model change auto-ignore failed", "error", err)
		}
	}
	if s.modelChangeStaleDays > 0 {
		if ignored, err := s.db.AutoIgnoreStaleModelChanges(s.modelChangeStaleDays); err != nil {
			s.logger.Warn("stale model change ignore failed", "error", err)
		} else if ignored > 0 {
			s.logger.Info("stale model changes ignored", "ignored", ignored, "days", s.modelChangeStaleDays)
		}
	}
	if s.siteProbeRetentionDays > 0 {
		if _, _, err := s.db.PruneSiteProbe(s.siteProbeRetentionDays); err != nil {
			s.logger.Warn("site probe prune failed", "error", err)
		}
	}
	if s.modelBlockRetentionDays > 0 {
		if deleted, err := s.db.PruneModelBlocks(time.Now().AddDate(0, 0, -s.modelBlockRetentionDays)); err != nil {
			s.logger.Warn("model block prune failed", "error", err)
		} else if deleted > 0 {
			s.logger.Info("model blocks pruned", "deleted", deleted, "retention_days", s.modelBlockRetentionDays)
		}
	}
	if s.probeRetentionDays > 0 {
		if results, tasks, health, err := s.db.PruneProbeHistory(time.Now().AddDate(0, 0, -s.probeRetentionDays)); err != nil {
			s.logger.Warn("probe history prune failed", "error", err)
		} else if results+tasks+health > 0 {
			s.logger.Info("probe history pruned", "results", results, "tasks", tasks, "model_health", health, "retention_days", s.probeRetentionDays)
		}
	}
	if s.unifyBatchRetentionDays > 0 {
		if batches, ops, err := s.db.PruneUndoneUnifyBatches(time.Now().AddDate(0, 0, -s.unifyBatchRetentionDays)); err != nil {
			s.logger.Warn("unified batch prune failed", "error", err)
		} else if batches > 0 {
			s.logger.Info("undone model unify batches pruned", "batches", batches, "ops", ops, "retention_days", s.unifyBatchRetentionDays)
		}
	}
	if s.jobRunRetentionDays > 0 {
		if deleted, err := s.db.PruneJobRuns(time.Now().AddDate(0, 0, -s.jobRunRetentionDays)); err != nil {
			s.logger.Warn("job run prune failed", "error", err)
		} else if deleted > 0 {
			s.logger.Info("job runs pruned", "deleted", deleted, "retention_days", s.jobRunRetentionDays)
		}
	}
	if s.auditCleanup != nil {
		if deleted, err := s.auditCleanup(); err != nil {
			s.logger.Warn("audit cleanup failed", "error", err)
		} else if deleted > 0 {
			s.logger.Info("audit events pruned", "deleted", deleted)
		}
	}
	// Adopted additions resolved their own reminder; always run, no knob.
	if _, err := s.db.ResolveAdoptedModelChanges(); err != nil {
		s.logger.Warn("model change adopt-resolve failed", "error", err)
	}
	// Retire pending removals that already flapped past the suppress
	// threshold; always run, no knob.
	if _, err := s.db.IgnoreFlappingModelChanges(); err != nil {
		s.logger.Warn("model change flap ignore failed", "error", err)
	}
	return nil
}
