package server

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/alishttt/alert-scheduler/internal/alerts"
	"github.com/alishttt/alert-scheduler/internal/scheduler"
	"github.com/robfig/cron/v3"
)

type handlers struct {
	store *alerts.Store
	sched *scheduler.Scheduler
}

func (h *handlers) health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *handlers) createAlert(w http.ResponseWriter, r *http.Request) {
	var a alerts.Alert
	if !decodeJSON(w, r, &a) {
		return
	}

	if a.Enabled == false {
		a.Enabled = true // default to enabled on create
	}

	if err := a.Validate(); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	// validate cron expression before storing
	if _, err := cron.ParseStandard(a.Schedule); err != nil {
		writeError(w, http.StatusBadRequest, "invalid schedule: "+err.Error())
		return
	}

	// validate SQL is parseable without executing
	if err := validateSQL(h.store.DB(), a.SQL); err != nil {
		writeError(w, http.StatusBadRequest, "invalid sql: "+err.Error())
		return
	}

	if err := h.store.Create(r.Context(), &a); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	if err := h.sched.Add(&a); err != nil {
		// stored but not scheduled — not fatal, log and move on
		_ = err
	}

	writeJSON(w, http.StatusCreated, &a)
}

func (h *handlers) listAlerts(w http.ResponseWriter, r *http.Request) {
	limit := queryInt(r, "limit", 20)
	offset := queryInt(r, "offset", 0)

	list, err := h.store.List(r.Context(), limit, offset)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if list == nil {
		list = []*alerts.Alert{}
	}
	writeJSON(w, http.StatusOK, list)
}

func (h *handlers) getAlert(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}

	a, err := h.store.GetByID(r.Context(), id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			writeError(w, http.StatusNotFound, "alert not found")
		} else {
			writeError(w, http.StatusInternalServerError, err.Error())
		}
		return
	}
	writeJSON(w, http.StatusOK, a)
}

func (h *handlers) updateAlert(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}

	existing, err := h.store.GetByID(r.Context(), id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			writeError(w, http.StatusNotFound, "alert not found")
		} else {
			writeError(w, http.StatusInternalServerError, err.Error())
		}
		return
	}

	if !decodeJSON(w, r, existing) {
		return
	}
	existing.ID = id

	if err := existing.Validate(); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if _, err := cron.ParseStandard(existing.Schedule); err != nil {
		writeError(w, http.StatusBadRequest, "invalid schedule: "+err.Error())
		return
	}
	if err := validateSQL(h.store.DB(), existing.SQL); err != nil {
		writeError(w, http.StatusBadRequest, "invalid sql: "+err.Error())
		return
	}

	if err := h.store.Update(r.Context(), existing); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	if err := h.sched.Reschedule(existing); err != nil {
		_ = err
	}

	writeJSON(w, http.StatusOK, existing)
}

func (h *handlers) deleteAlert(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}

	h.sched.Remove(id)

	if err := h.store.Delete(r.Context(), id); err != nil {
		if err.Error() == "alert "+strconv.FormatInt(id, 10)+" not found" {
			writeError(w, http.StatusNotFound, "alert not found")
		} else {
			writeError(w, http.StatusInternalServerError, err.Error())
		}
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *handlers) listRuns(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}

	before := time.Now().Add(time.Second) // default: up to now
	if s := r.URL.Query().Get("before"); s != "" {
		t, err := time.Parse(time.RFC3339, s)
		if err != nil {
			writeError(w, http.StatusBadRequest, "before must be RFC3339 timestamp")
			return
		}
		before = t
	}

	runs, err := h.store.ListRuns(r.Context(), id, before, 100)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if runs == nil {
		runs = []*alerts.AlertRun{}
	}
	writeJSON(w, http.StatusOK, runs)
}

func (h *handlers) runNow(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}

	a, err := h.store.GetByID(r.Context(), id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			writeError(w, http.StatusNotFound, "alert not found")
		} else {
			writeError(w, http.StatusInternalServerError, err.Error())
		}
		return
	}

	h.sched.RunNow(r.Context(), a)
	writeJSON(w, http.StatusAccepted, map[string]string{"status": "queued"})
}

// validateSQL prepares the statement to check syntax without executing it.
func validateSQL(db *sql.DB, query string) error {
	stmt, err := db.PrepareContext(context.Background(), query)
	if err != nil {
		return err
	}
	return stmt.Close()
}

func pathID(w http.ResponseWriter, r *http.Request) (int64, bool) {
	s := r.PathValue("id")
	id, err := strconv.ParseInt(s, 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, "id must be a positive integer")
		return 0, false
	}
	return id, true
}

func decodeJSON(w http.ResponseWriter, r *http.Request, v any) bool {
	if err := json.NewDecoder(r.Body).Decode(v); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func queryInt(r *http.Request, key string, def int) int {
	s := r.URL.Query().Get(key)
	if s == "" {
		return def
	}
	v, err := strconv.Atoi(s)
	if err != nil || v < 0 {
		return def
	}
	return v
}
