package alerts_test

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	"github.com/alishttt/alert-scheduler/internal/alerts"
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

func sampleAlert() *alerts.Alert {
	return &alerts.Alert{
		Name:            "test_alert",
		Schedule:        "*/5 * * * *",
		SQL:             "SELECT 42",
		Threshold:       10,
		Comparator:      "gt",
		WebhookURL:      "http://example.com/hook",
		WebhookTemplate: "value: {{.value}}",
		Enabled:         true,
	}
}

func TestCRUD(t *testing.T) {
	store := alerts.NewStore(newTestDB(t))
	ctx := context.Background()

	a := sampleAlert()
	if err := store.Create(ctx, a); err != nil {
		t.Fatalf("create: %v", err)
	}
	if a.ID == 0 {
		t.Fatal("expected non-zero ID after create")
	}

	got, err := store.GetByID(ctx, a.ID)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Name != a.Name {
		t.Errorf("name: got %q, want %q", got.Name, a.Name)
	}

	got.Name = "updated_alert"
	if err := store.Update(ctx, got); err != nil {
		t.Fatalf("update: %v", err)
	}

	list, err := store.List(ctx, 10, 0)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(list) != 1 {
		t.Fatalf("expected 1 alert, got %d", len(list))
	}
	if list[0].Name != "updated_alert" {
		t.Errorf("list name: got %q", list[0].Name)
	}

	if err := store.Delete(ctx, a.ID); err != nil {
		t.Fatalf("delete: %v", err)
	}

	list, err = store.List(ctx, 10, 0)
	if err != nil {
		t.Fatalf("list after delete: %v", err)
	}
	if len(list) != 0 {
		t.Fatalf("expected 0 alerts after delete, got %d", len(list))
	}
}

func TestCascadeDelete(t *testing.T) {
	store := alerts.NewStore(newTestDB(t))
	ctx := context.Background()

	a := sampleAlert()
	if err := store.Create(ctx, a); err != nil {
		t.Fatalf("create: %v", err)
	}

	v := 42.0
	run := &alerts.AlertRun{
		AlertID:       a.ID,
		RanAt:         time.Now(),
		QueryValue:    &v,
		Triggered:     true,
		WebhookStatus: "sent",
		DurationMS:    15,
	}
	if err := store.InsertRun(ctx, run); err != nil {
		t.Fatalf("insert run: %v", err)
	}

	if err := store.Delete(ctx, a.ID); err != nil {
		t.Fatalf("delete alert: %v", err)
	}

	// runs should be gone due to ON DELETE CASCADE
	runs, err := store.ListRuns(ctx, a.ID, time.Now().Add(time.Hour), 10)
	if err != nil {
		t.Fatalf("list runs: %v", err)
	}
	if len(runs) != 0 {
		t.Errorf("expected cascade delete of runs, got %d", len(runs))
	}
}

func TestListEnabled(t *testing.T) {
	store := alerts.NewStore(newTestDB(t))
	ctx := context.Background()

	a1 := sampleAlert()
	a1.Name = "enabled_one"
	_ = store.Create(ctx, a1)

	a2 := sampleAlert()
	a2.Name = "disabled_one"
	a2.Enabled = false
	_ = store.Create(ctx, a2)

	list, err := store.ListEnabled(ctx)
	if err != nil {
		t.Fatalf("list enabled: %v", err)
	}
	if len(list) != 1 || list[0].Name != "enabled_one" {
		t.Errorf("expected only enabled alert, got %+v", list)
	}
}
