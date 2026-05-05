package webhook

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"time"
)

type Client struct {
	http    *http.Client
	retries int
}

func NewClient(timeout time.Duration) *Client {
	return &Client{
		http:    &http.Client{Timeout: timeout},
		retries: 3,
	}
}

// Send POSTs payload to url, retrying on 5xx or timeout.
// 4xx responses are not retried — they indicate a permanent client error.
func (c *Client) Send(ctx context.Context, url string, payload []byte) error {
	var lastErr error
	delays := []time.Duration{1 * time.Second, 2 * time.Second, 4 * time.Second}

	for attempt := 0; attempt < c.retries; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(delays[attempt-1]):
			}
		}

		err := c.doRequest(ctx, url, payload)
		if err == nil {
			return nil
		}

		// permanent client errors — no retry
		if isClientError(err) {
			return err
		}

		lastErr = err
	}
	return lastErr
}

type statusError struct {
	code int
}

func (e *statusError) Error() string {
	return fmt.Sprintf("webhook responded with HTTP %d", e.code)
}

func isClientError(err error) bool {
	if se, ok := err.(*statusError); ok {
		return se.code >= 400 && se.code < 500
	}
	return false
}

func (c *Client) doRequest(ctx context.Context, url string, payload []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return &statusError{code: resp.StatusCode}
	}
	return nil
}
