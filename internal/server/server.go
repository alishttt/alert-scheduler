package server

import (
	"net/http"

	"github.com/alishttt/alert-scheduler/internal/alerts"
	"github.com/alishttt/alert-scheduler/internal/scheduler"
)

func NewMux(store *alerts.Store, sched *scheduler.Scheduler) http.Handler {
	h := &handlers{store: store, sched: sched}
	mux := http.NewServeMux()

	mux.HandleFunc("GET /health", h.health)
	mux.HandleFunc("POST /alerts", h.createAlert)
	mux.HandleFunc("GET /alerts", h.listAlerts)
	mux.HandleFunc("GET /alerts/{id}", h.getAlert)
	mux.HandleFunc("PUT /alerts/{id}", h.updateAlert)
	mux.HandleFunc("DELETE /alerts/{id}", h.deleteAlert)
	mux.HandleFunc("GET /alerts/{id}/runs", h.listRuns)
	mux.HandleFunc("POST /alerts/{id}/run", h.runNow)

	return mux
}
