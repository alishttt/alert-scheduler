package scheduler

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"text/template"
	"time"

	"github.com/alishttt/alert-scheduler/internal/alerts"
)

type webhookSender interface {
	Send(ctx context.Context, url string, payload []byte) error
}

// RunAlert executes a single alert: runs SQL, compares result, fires webhook if triggered.
// Always writes one row to alert_runs regardless of outcome.
func RunAlert(ctx context.Context, a *alerts.Alert, db *sql.DB, store *alerts.Store, wh webhookSender) {
	start := time.Now()
	run := &alerts.AlertRun{
		AlertID: a.ID,
		RanAt:   start,
	}

	value, err := executeSQL(ctx, db, a.SQL)
	if err != nil {
		run.ErrorMessage = fmt.Sprintf("sql error: %v", err)
		run.WebhookStatus = "skipped"
		_ = store.InsertRun(ctx, run)
		return
	}

	run.QueryValue = &value
	run.Triggered = a.Compare(value)
	run.DurationMS = time.Since(start).Milliseconds()

	if !run.Triggered {
		run.WebhookStatus = "skipped"
		_ = store.InsertRun(ctx, run)
		return
	}

	payload, err := buildPayload(a, value)
	if err != nil {
		run.ErrorMessage = fmt.Sprintf("template error: %v", err)
		run.WebhookStatus = "failed"
		_ = store.InsertRun(ctx, run)
		return
	}

	if err := wh.Send(ctx, a.WebhookURL, payload); err != nil {
		run.WebhookStatus = "failed"
		run.ErrorMessage = fmt.Sprintf("webhook error: %v", err)
	} else {
		run.WebhookStatus = "sent"
	}

	run.DurationMS = time.Since(start).Milliseconds()
	_ = store.InsertRun(ctx, run)
}

func executeSQL(ctx context.Context, db *sql.DB, query string) (float64, error) {
	row := db.QueryRowContext(ctx, query)
	var value float64
	if err := row.Scan(&value); err != nil {
		return 0, fmt.Errorf("query must return a single numeric row: %w", err)
	}
	return value, nil
}

func buildPayload(a *alerts.Alert, value float64) ([]byte, error) {
	tmplStr := a.WebhookTemplate
	if tmplStr == "" {
		tmplStr = `{"alert":"{{.name}}","value":{{.value}}}`
	}

	tmpl, err := template.New("webhook").Parse(
		`{"text":"` + tmplStr + `"}`,
	)
	if err != nil {
		return nil, err
	}

	// for simple use, build a plain JSON payload around the rendered message
	var msg bytes.Buffer
	if err := tmpl.Execute(&msg, map[string]any{
		"name":  a.Name,
		"value": value,
	}); err != nil {
		return nil, err
	}
	return msg.Bytes(), nil
}
