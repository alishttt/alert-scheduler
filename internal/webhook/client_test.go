package webhook_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alishttt/alert-scheduler/internal/webhook"
)

func TestSendSuccess(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	c := webhook.NewClient(5 * time.Second)
	if err := c.Send(context.Background(), srv.URL, []byte(`{"test":1}`)); err != nil {
		t.Fatalf("expected success, got: %v", err)
	}
}

func TestSend4xxNoRetry(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv.Close()

	c := webhook.NewClient(5 * time.Second)
	err := c.Send(context.Background(), srv.URL, []byte(`{}`))
	if err == nil {
		t.Fatal("expected error on 4xx")
	}
	if calls.Load() != 1 {
		t.Errorf("expected exactly 1 call on 4xx (no retry), got %d", calls.Load())
	}
}

func TestSend5xxRetries(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	// zero timeout for retries so test doesn't actually sleep
	c := webhook.NewClient(5 * time.Second)
	err := c.Send(context.Background(), srv.URL, []byte(`{}`))
	if err == nil {
		t.Fatal("expected error after all retries")
	}
	if calls.Load() != 3 {
		t.Errorf("expected 3 attempts on 5xx, got %d", calls.Load())
	}
}

func TestSendContextCancelled(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // already cancelled

	c := webhook.NewClient(5 * time.Second)
	err := c.Send(ctx, srv.URL, []byte(`{}`))
	if err == nil {
		t.Fatal("expected error with cancelled context")
	}
}
