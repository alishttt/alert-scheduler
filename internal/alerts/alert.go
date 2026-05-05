package alerts

import (
	"errors"
	"strings"
	"time"
)

type Alert struct {
	ID              int64     `json:"id"`
	Name            string    `json:"name"`
	Schedule        string    `json:"schedule"`
	SQL             string    `json:"sql"`
	Threshold       float64   `json:"threshold"`
	Comparator      string    `json:"comparator"`
	WebhookURL      string    `json:"webhook_url"`
	WebhookTemplate string    `json:"webhook_template"`
	Enabled         bool      `json:"enabled"`
	CreatedAt       time.Time `json:"created_at"`
	UpdatedAt       time.Time `json:"updated_at"`
}

type AlertRun struct {
	ID            int64     `json:"id"`
	AlertID       int64     `json:"alert_id"`
	RanAt         time.Time `json:"ran_at"`
	QueryValue    *float64  `json:"query_value"`
	Triggered     bool      `json:"triggered"`
	WebhookStatus string    `json:"webhook_status"`
	ErrorMessage  string    `json:"error_message,omitempty"`
	DurationMS    int64     `json:"duration_ms"`
}

var validComparators = map[string]bool{
	"gt": true, "lt": true, "eq": true,
	"ne": true, "gte": true, "lte": true,
}

func (a *Alert) Validate() error {
	if strings.TrimSpace(a.Name) == "" {
		return errors.New("name is required")
	}
	if strings.TrimSpace(a.Schedule) == "" {
		return errors.New("schedule is required")
	}
	if strings.TrimSpace(a.SQL) == "" {
		return errors.New("sql is required")
	}
	if !validComparators[a.Comparator] {
		return errors.New("comparator must be one of: gt, lt, eq, ne, gte, lte")
	}
	if strings.TrimSpace(a.WebhookURL) == "" {
		return errors.New("webhook_url is required")
	}
	return nil
}

// Compare applies the alert's comparator to a query result value.
func (a *Alert) Compare(value float64) bool {
	switch a.Comparator {
	case "gt":
		return value > a.Threshold
	case "lt":
		return value < a.Threshold
	case "eq":
		return value == a.Threshold
	case "ne":
		return value != a.Threshold
	case "gte":
		return value >= a.Threshold
	case "lte":
		return value <= a.Threshold
	}
	return false
}
