package server_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alishttt/alert-scheduler/internal/alerts"
	"github.com/alishttt/alert-scheduler/internal/scheduler"
	"github.com/alishttt/alert-scheduler/internal/server"
	"github.com/alishttt/alert-scheduler/internal/webhook"
	_ "modernc.org/sqlite"
)

func newTestServer(t *testing.T) (http.Handler, *alerts.Store) {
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

	store := alerts.NewStore(db)
	wh := webhook.NewClient(5 * time.Second)
	sched := scheduler.New(store, wh)

	t.Cleanup(func() { db.Close() })
	return server.NewMux(store, sched), store
}

func idStr(id int64) string {
	return strconv.FormatInt(id, 10)
}

func TestHealthHandler(t *testing.T) {
	mux, _ := newTestServer(t)
	req := httptest.NewRequest("GET", "/health", nil)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
}

func TestCreateAndGetAlert(t *testing.T) {
	mux, _ := newTestServer(t)

	body := `{
		"name": "stock_alert",
		"schedule": "*/5 * * * *",
		"sql": "SELECT 42",
		"threshold": 10,
		"comparator": "gt",
		"webhook_url": "http://example.com/hook"
	}`

	req := httptest.NewRequest("POST", "/alerts", bytes.NewBufferString(body))
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	if w.Code != http.StatusCreated {
		t.Fatalf("create: expected 201, got %d: %s", w.Code, w.Body.String())
	}

	var created alerts.Alert
	if err := json.NewDecoder(w.Body).Decode(&created); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if created.ID == 0 {
		t.Fatal("expected non-zero ID")
	}

	req = httptest.NewRequest("GET", "/alerts/"+idStr(created.ID), nil)
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("get: expected 200, got %d", w.Code)
	}
}

func TestCreateAlertInvalidCron(t *testing.T) {
	mux, _ := newTestServer(t)
	body := `{"name":"x","schedule":"not-a-cron","sql":"SELECT 1","threshold":1,"comparator":"gt","webhook_url":"http://x.com"}`
	req := httptest.NewRequest("POST", "/alerts", bytes.NewBufferString(body))
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400 on bad cron, got %d", w.Code)
	}
}

func TestCreateAlertInvalidComparator(t *testing.T) {
	mux, _ := newTestServer(t)
	body := `{"name":"x","schedule":"* * * * *","sql":"SELECT 1","threshold":1,"comparator":"bad","webhook_url":"http://x.com"}`
	req := httptest.NewRequest("POST", "/alerts", bytes.NewBufferString(body))
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400 on bad comparator, got %d", w.Code)
	}
}

func TestListAlerts(t *testing.T) {
	mux, _ := newTestServer(t)

	for _, name := range []string{"a1", "a2"} {
		body := `{"name":"` + name + `","schedule":"* * * * *","sql":"SELECT 1","threshold":0,"comparator":"gt","webhook_url":"http://x.com"}`
		req := httptest.NewRequest("POST", "/alerts", bytes.NewBufferString(body))
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, req)
		if w.Code != http.StatusCreated {
			t.Fatalf("create %s: %d %s", name, w.Code, w.Body.String())
		}
	}

	req := httptest.NewRequest("GET", "/alerts?limit=10&offset=0", nil)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	var list []*alerts.Alert
	if err := json.NewDecoder(w.Body).Decode(&list); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(list) != 2 {
		t.Errorf("expected 2 alerts, got %d", len(list))
	}
}

func TestDeleteAlert(t *testing.T) {
	mux, _ := newTestServer(t)

	body := `{"name":"to_delete","schedule":"* * * * *","sql":"SELECT 1","threshold":0,"comparator":"gt","webhook_url":"http://x.com"}`
	req := httptest.NewRequest("POST", "/alerts", bytes.NewBufferString(body))
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	var created alerts.Alert
	_ = json.NewDecoder(w.Body).Decode(&created)

	req = httptest.NewRequest("DELETE", "/alerts/"+idStr(created.ID), nil)
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusNoContent {
		t.Errorf("expected 204, got %d", w.Code)
	}
}

func TestUpdateAlert(t *testing.T) {
	mux, _ := newTestServer(t)

	createBody := `{"name":"upd_alert","schedule":"* * * * *","sql":"SELECT 1","threshold":0,"comparator":"gt","webhook_url":"http://x.com"}`
	req := httptest.NewRequest("POST", "/alerts", bytes.NewBufferString(createBody))
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	var created alerts.Alert
	_ = json.NewDecoder(w.Body).Decode(&created)

	updateBody := `{"name":"upd_alert","schedule":"*/10 * * * *","sql":"SELECT 2","threshold":5,"comparator":"gte","webhook_url":"http://x.com","enabled":true}`
	req = httptest.NewRequest("PUT", "/alerts/"+idStr(created.ID), bytes.NewBufferString(updateBody))
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d: %s", w.Code, w.Body.String())
	}
}

func TestRunNowEndpoint(t *testing.T) {
	var webhookHits atomic.Int32
	webhookSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		webhookHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer webhookSrv.Close()

	db, _ := sql.Open("sqlite", ":memory:")
	db.SetMaxOpenConns(1)
	schema, _ := os.ReadFile("../../migrations/schema.sql")
	_, _ = db.Exec(string(schema))
	store := alerts.NewStore(db)
	wh := webhook.NewClient(5 * time.Second)
	sched := scheduler.New(store, wh)

	a := &alerts.Alert{
		Name:       "manual_run",
		Schedule:   "0 0 1 1 *",
		SQL:        "SELECT 99",
		Threshold:  10,
		Comparator: "gt",
		WebhookURL: webhookSrv.URL,
		Enabled:    true,
	}
	_ = store.Create(context.Background(), a)

	mux := server.NewMux(store, sched)
	req := httptest.NewRequest("POST", "/alerts/"+idStr(a.ID)+"/run", nil)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	if w.Code != http.StatusAccepted {
		t.Errorf("expected 202, got %d", w.Code)
	}

	time.Sleep(300 * time.Millisecond)

	if webhookHits.Load() != 1 {
		t.Errorf("expected 1 webhook hit, got %d", webhookHits.Load())
	}
}
