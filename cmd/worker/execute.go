package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/PrathamPeriwal/Pacer/internal/job"
	"github.com/PrathamPeriwal/Pacer/internal/store"
)

// webhookClient does not follow redirects. A 3xx is a failed delivery, not
// a silent switch to GET on whatever Location says.
var webhookClient = &http.Client{
	Timeout: 10 * time.Second,
	CheckRedirect: func(req *http.Request, via []*http.Request) error {
		return http.ErrUseLastResponse
	},
}

// execute runs a Run's payload.
//
// Two payload shapes share this function. The original demo payload
// ({"message","sleep_ms","fail"}) still logs, sleeps, or returns a
// simulated error. A payload with webhook_url POSTs that JSON to the URL
// once per run id. There is still no Executor interface: two shapes inside
// one function is the point where a second kind showed up, and a registry
// would only rename this branch.
//
// Webhook idempotency is two layers. webhook_deliveries skips the POST
// once a previous attempt has been marked delivered. The Idempotency-Key
// header (the run id) is what covers the remaining window: the POST
// succeeded and the process died before MarkWebhookDelivered. A receiver
// that stores that key will collapse the retry; one that does not will
// see a second POST. 409 is treated as success, the status a receiver
// uses for "this key was already applied."
func execute(ctx context.Context, s *store.Store, runID job.RunID, payload []byte) error {
	var p struct {
		Message    string `json:"message"`
		SleepMs    int    `json:"sleep_ms"`
		Fail       bool   `json:"fail"`
		WebhookURL string `json:"webhook_url"`
	}
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("execute: invalid payload: %w", err)
	}

	if p.SleepMs > 0 {
		select {
		case <-time.After(time.Duration(p.SleepMs) * time.Millisecond):
		case <-ctx.Done():
			// Shutdown was requested mid-execution. We don't have a way
			// to actually cancel "real" work yet (there isn't any) -- for
			// now this just stops waiting and reports the run as failed
			// so it gets retried by whichever worker picks it up next.
			return ctx.Err()
		}
	}

	if p.WebhookURL != "" {
		return postWebhook(ctx, s, runID, p.WebhookURL, payload)
	}

	if p.Fail {
		return fmt.Errorf("execute: simulated failure")
	}

	log.Printf("executed: %s", p.Message)
	return nil
}

func postWebhook(ctx context.Context, s *store.Store, runID job.RunID, rawURL string, body []byte) error {
	if s == nil {
		return fmt.Errorf("execute: webhook %q: no store", rawURL)
	}
	u, err := url.Parse(rawURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("execute: webhook url must be http(s) with a host, got %q", rawURL)
	}

	delivered, err := s.ReserveWebhookDelivery(ctx, runID, rawURL)
	if err != nil {
		return err
	}
	if delivered {
		log.Printf("run %d: webhook already delivered, skipping POST", runID)
		return nil
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, rawURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("execute: webhook request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", strconv.FormatInt(int64(runID), 10))

	resp, err := webhookClient.Do(req)
	if err != nil {
		return fmt.Errorf("execute: webhook POST: %w", err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)

	if !webhookAccepted(resp.StatusCode) {
		return fmt.Errorf("execute: webhook POST: status %d", resp.StatusCode)
	}
	if err := s.MarkWebhookDelivered(ctx, runID); err != nil {
		return err
	}
	log.Printf("run %d: webhook delivered to %s", runID, rawURL)
	return nil
}

func webhookAccepted(status int) bool {
	return (status >= 200 && status < 300) || status == http.StatusConflict
}
