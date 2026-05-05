package alerts

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

type Store struct {
	db *sql.DB
}

func NewStore(db *sql.DB) *Store {
	return &Store{db: db}
}

func (s *Store) Create(ctx context.Context, a *Alert) error {
	now := time.Now().UTC().Format(time.RFC3339)
	res, err := s.db.ExecContext(ctx,
		`INSERT INTO alerts (name, schedule, sql, threshold, comparator, webhook_url, webhook_template, enabled, created_at, updated_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		a.Name, a.Schedule, a.SQL, a.Threshold, a.Comparator,
		a.WebhookURL, a.WebhookTemplate, boolToInt(a.Enabled), now, now,
	)
	if err != nil {
		return err
	}
	a.ID, err = res.LastInsertId()
	return err
}

func (s *Store) GetByID(ctx context.Context, id int64) (*Alert, error) {
	row := s.db.QueryRowContext(ctx,
		`SELECT id, name, schedule, sql, threshold, comparator, webhook_url, webhook_template, enabled, created_at, updated_at
		 FROM alerts WHERE id = ?`, id)
	return scanAlert(row)
}

func (s *Store) List(ctx context.Context, limit, offset int) ([]*Alert, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, name, schedule, sql, threshold, comparator, webhook_url, webhook_template, enabled, created_at, updated_at
		 FROM alerts ORDER BY id LIMIT ? OFFSET ?`, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []*Alert
	for rows.Next() {
		a, err := scanAlertRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (s *Store) Update(ctx context.Context, a *Alert) error {
	now := time.Now().UTC().Format(time.RFC3339)
	res, err := s.db.ExecContext(ctx,
		`UPDATE alerts SET name=?, schedule=?, sql=?, threshold=?, comparator=?, webhook_url=?, webhook_template=?, enabled=?, updated_at=?
		 WHERE id=?`,
		a.Name, a.Schedule, a.SQL, a.Threshold, a.Comparator,
		a.WebhookURL, a.WebhookTemplate, boolToInt(a.Enabled), now, a.ID,
	)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("alert %d not found", a.ID)
	}
	return nil
}

func (s *Store) Delete(ctx context.Context, id int64) error {
	// PRAGMA foreign_keys=ON ensures alert_runs cascade on delete
	res, err := s.db.ExecContext(ctx, `DELETE FROM alerts WHERE id=?`, id)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("alert %d not found", id)
	}
	return nil
}

func (s *Store) ListEnabled(ctx context.Context) ([]*Alert, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, name, schedule, sql, threshold, comparator, webhook_url, webhook_template, enabled, created_at, updated_at
		 FROM alerts WHERE enabled=1`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []*Alert
	for rows.Next() {
		a, err := scanAlertRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (s *Store) InsertRun(ctx context.Context, run *AlertRun) error {
	ranAt := run.RanAt.UTC().Format(time.RFC3339)
	res, err := s.db.ExecContext(ctx,
		`INSERT INTO alert_runs (alert_id, ran_at, query_value, triggered, webhook_status, error_message, duration_ms)
		 VALUES (?, ?, ?, ?, ?, ?, ?)`,
		run.AlertID, ranAt, run.QueryValue, boolToInt(run.Triggered),
		run.WebhookStatus, run.ErrorMessage, run.DurationMS,
	)
	if err != nil {
		return err
	}
	run.ID, err = res.LastInsertId()
	return err
}

func (s *Store) ListRuns(ctx context.Context, alertID int64, before time.Time, limit int) ([]*AlertRun, error) {
	beforeStr := before.UTC().Format(time.RFC3339)
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, alert_id, ran_at, query_value, triggered, webhook_status, error_message, duration_ms
		 FROM alert_runs WHERE alert_id=? AND ran_at < ? ORDER BY ran_at DESC LIMIT ?`,
		alertID, beforeStr, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []*AlertRun
	for rows.Next() {
		r, err := scanRun(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// DB exposes the underlying connection so scheduler can run alert SQL queries.
func (s *Store) DB() *sql.DB {
	return s.db
}

func scanAlert(row *sql.Row) (*Alert, error) {
	var a Alert
	var enabledInt int
	var createdAt, updatedAt string
	err := row.Scan(
		&a.ID, &a.Name, &a.Schedule, &a.SQL, &a.Threshold, &a.Comparator,
		&a.WebhookURL, &a.WebhookTemplate, &enabledInt, &createdAt, &updatedAt,
	)
	if err != nil {
		return nil, err
	}
	a.Enabled = enabledInt == 1
	a.CreatedAt, _ = time.Parse(time.RFC3339, createdAt)
	a.UpdatedAt, _ = time.Parse(time.RFC3339, updatedAt)
	return &a, nil
}

func scanAlertRow(rows *sql.Rows) (*Alert, error) {
	var a Alert
	var enabledInt int
	var createdAt, updatedAt string
	err := rows.Scan(
		&a.ID, &a.Name, &a.Schedule, &a.SQL, &a.Threshold, &a.Comparator,
		&a.WebhookURL, &a.WebhookTemplate, &enabledInt, &createdAt, &updatedAt,
	)
	if err != nil {
		return nil, err
	}
	a.Enabled = enabledInt == 1
	a.CreatedAt, _ = time.Parse(time.RFC3339, createdAt)
	a.UpdatedAt, _ = time.Parse(time.RFC3339, updatedAt)
	return &a, nil
}

func scanRun(rows *sql.Rows) (*AlertRun, error) {
	var r AlertRun
	var triggeredInt int
	var ranAt string
	var queryValue sql.NullFloat64
	var errMsg sql.NullString
	err := rows.Scan(
		&r.ID, &r.AlertID, &ranAt, &queryValue,
		&triggeredInt, &r.WebhookStatus, &errMsg, &r.DurationMS,
	)
	if err != nil {
		return nil, err
	}
	r.Triggered = triggeredInt == 1
	if queryValue.Valid {
		v := queryValue.Float64
		r.QueryValue = &v
	}
	if errMsg.Valid {
		r.ErrorMessage = errMsg.String
	}
	r.RanAt, _ = time.Parse(time.RFC3339, ranAt)
	return &r, nil
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
