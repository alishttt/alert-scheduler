package main

import (
	"context"
	"database/sql"
	"embed"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/alishttt/alert-scheduler/internal/alerts"
	"github.com/alishttt/alert-scheduler/internal/scheduler"
	"github.com/alishttt/alert-scheduler/internal/server"
	"github.com/alishttt/alert-scheduler/internal/webhook"
	_ "modernc.org/sqlite"
)

//go:embed migrations/schema.sql
var schemaFS embed.FS

func main() {
	addr := os.Getenv("ADDR")
	if addr == "" {
		addr = ":8080"
	}

	dbPath := os.Getenv("DB_PATH")
	if dbPath == "" {
		dbPath = "alerts.db"
	}

	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		log.Fatalf("open db: %v", err)
	}
	defer db.Close()

	// SQLite doesn't handle concurrent writes well, so single writer is safer
	db.SetMaxOpenConns(1)

	if err := runMigrations(db); err != nil {
		log.Fatalf("migrations: %v", err)
	}

	store := alerts.NewStore(db)
	webhookClient := webhook.NewClient(10 * time.Second)
	sched := scheduler.New(store, webhookClient)

	if err := sched.Start(); err != nil {
		log.Fatalf("start scheduler: %v", err)
	}

	mux := server.NewMux(store, sched)
	srv := &http.Server{
		Addr:         addr,
		Handler:      mux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  120 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("listening on %s", addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("listen: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("shutting down...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("http shutdown: %v", err)
	}

	sched.Stop(shutdownCtx)
	log.Println("done")
}

func runMigrations(db *sql.DB) error {
	schema, err := schemaFS.ReadFile("migrations/schema.sql")
	if err != nil {
		return err
	}
	_, err = db.Exec(string(schema))
	return err
}
