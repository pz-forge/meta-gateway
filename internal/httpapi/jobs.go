package httpapi

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/lan/meta-gateway/internal/store"
)

type JobsHandler struct {
	db *store.DB
}

func NewJobsHandler(db *store.DB) *JobsHandler {
	return &JobsHandler{db: db}
}

func (h *JobsHandler) Register(r chi.Router) {
	r.Get("/jobs", h.list)
}

type jobRunView struct {
	ID         int64           `json:"id"`
	Job        string          `json:"job"`
	StartedAt  string          `json:"started_at"`
	DurationMs int64           `json:"duration_ms"`
	Status     string          `json:"status"`
	Error      string          `json:"error,omitempty"`
	Summary    json.RawMessage `json:"summary,omitempty"`
}

func jobRunToView(run store.JobRun) jobRunView {
	view := jobRunView{
		ID:         run.ID,
		Job:        run.Job,
		StartedAt:  run.StartedAt,
		DurationMs: run.DurationMs,
		Status:     run.Status,
		Error:      run.Error,
	}
	if run.Summary != "" && json.Valid([]byte(run.Summary)) {
		view.Summary = json.RawMessage(run.Summary)
	}
	return view
}

func (h *JobsHandler) list(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit := 50
	if raw := q.Get("limit"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 1 || parsed > 500 {
			writeError(w, 400, "limit must be between 1 and 500")
			return
		}
		limit = parsed
	}
	jobFilter := strings.TrimSpace(q.Get("job"))
	statusFilter := strings.TrimSpace(q.Get("status"))
	latest, err := h.db.LatestJobRuns()
	if err != nil {
		writeError(w, 500, "failed to list latest job runs")
		return
	}
	recent, err := h.db.RecentJobRunsFiltered(store.JobRunFilter{Job: jobFilter, Status: statusFilter, Limit: limit})
	if err != nil {
		writeError(w, 500, "failed to list recent job runs")
		return
	}
	latestViews := make([]jobRunView, 0, len(latest))
	for _, run := range latest {
		if jobFilter != "" && run.Job != jobFilter {
			continue
		}
		if statusFilter != "" && run.Status != statusFilter {
			continue
		}
		latestViews = append(latestViews, jobRunToView(run))
	}
	recentViews := make([]jobRunView, 0, len(recent))
	for _, run := range recent {
		recentViews = append(recentViews, jobRunToView(run))
	}
	writeJSON(w, 200, map[string]any{
		"latest": latestViews,
		"recent": recentViews,
	})
}
