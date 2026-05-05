package scheduler_test

import (
	"context"
	"database/sql"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alishttt/alert-scheduler/internal/alerts"
	"github.com/alishttt/alert-scheduler/internal/scheduler"
	"github.com/alishttt/alert-scheduler/internal/webhook"
	_ "modernc.org/sqlite"
)

func newTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	db.SetMaxOpenConns(1)

	schema, err := os.ReadFile("../../migrations/schema.sql")
	if err != nil {
		t.Fatalf("read schema: %v", err)
	}
	if _, err := db.Exec(string(schema)); err != nil {
		t.Fatalf("exec schema: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func TestRunNow(t *testing.T) {
	var webhookCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		webhookCalls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	db := newTestDB(t)
	store := alerts.NewStore(db)
	wh := webhook.NewClient(5 * time.Second)
	sched := scheduler.New(store, wh)

	ctx := context.Background()
	a := &alerts.Alert{
		Name:       "test_run_now",
		Schedule:   "0 0 1 1 *", // never fires automatically
		SQL:        "SELECT 42",
		Threshold:  10,
		Comparator: "gt",
		WebhookURL: srv.URL,
		Enabled:    true,
	}
	if err := store.Create(ctx, a); err != nil {
		t.Fatalf("create alert: %v", err)
	}

	sched.RunNow(ctx, a)

	// give the goroutine time to finish
	time.Sleep(200 * time.Millisecond)

	stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sched.Stop(stopCtx)

	if webhookCalls.Load() != 1 {
		t.Errorf("expected 1 webhook call, got %d", webhookCalls.Load())
	}

	runs, err := store.ListRuns(ctx, a.ID, time.Now().Add(time.Hour), 10)
	if err != nil {
		t.Fatalf("list runs: %v", err)
	}
	if len(runs) != 1 {
		t.Fatalf("expected 1 run record, got %d", len(runs))
	}
	if !runs[0].Triggered {
		t.Error("expected run to be triggered")
	}
	if runs[0].WebhookStatus != "sent" {
		t.Errorf("expected webhook_status=sent, got %q", runs[0].WebhookStatus)
	}
}

func TestRunNowBelowThreshold(t *testing.T) {
	var webhookCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		webhookCalls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	db := newTestDB(t)
	store := alerts.NewStore(db)
	wh := webhook.NewClient(5 * time.Second)
	sched := scheduler.New(store, wh)

	ctx := context.Background()
	a := &alerts.Alert{
		Name:       "below_threshold",
		Schedule:   "0 0 1 1 *",
		SQL:        "SELECT 5",  // 5 is NOT gt 10
		Threshold:  10,
		Comparator: "gt",
		WebhookURL: srv.URL,
		Enabled:    true,
	}
	if err := store.Create(ctx, a); err != nil {
		t.Fatalf("create alert: %v", err)
	}

	sched.RunNow(ctx, a)
	time.Sleep(200 * time.Millisecond)

	stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sched.Stop(stopCtx)

	if webhookCalls.Load() != 0 {
		t.Errorf("expected no webhook call, got %d", webhookCalls.Load())
	}

	runs, err := store.ListRuns(ctx, a.ID, time.Now().Add(time.Hour), 10)
	if err != nil {
		t.Fatalf("list runs: %v", err)
	}
	if len(runs) != 1 {
		t.Fatalf("expected 1 run record, got %d", len(runs))
	}
	if runs[0].Triggered {
		t.Error("expected run NOT to be triggered")
	}
	if runs[0].WebhookStatus != "skipped" {
		t.Errorf("expected webhook_status=skipped, got %q", runs[0].WebhookStatus)
	}
}

func TestAddRemove(t *testing.T) {
	db := newTestDB(t)
	store := alerts.NewStore(db)
	wh := webhook.NewClient(5 * time.Second)
	sched := scheduler.New(store, wh)

	a := &alerts.Alert{
		ID:         99,
		Name:       "dynamic",
		Schedule:   "* * * * *",
		Comparator: "gt",
		WebhookURL: "http://example.com",
		Enabled:    true,
	}

	if err := sched.Add(a); err != nil {
		t.Fatalf("add: %v", err)
	}
	// remove should not panic
	sched.Remove(a.ID)
	sched.Remove(a.ID) // idempotent
}
