package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PrathamPeriwal/Pacer/internal/job"
	"github.com/PrathamPeriwal/Pacer/internal/store"
)

func TestExecuteDemoPayload(t *testing.T) {
	if err := execute(context.Background(), nil, 0, []byte(`{"message":"hi"}`)); err != nil {
		t.Fatal(err)
	}
	err := execute(context.Background(), nil, 0, []byte(`{"fail":true}`))
	if err == nil {
		t.Fatal("fail payload returned nil")
	}
	err = execute(context.Background(), nil, 0, []byte(`{"webhook_url":"ftp://example.com/hook"}`))
	if err == nil {
		t.Fatal("non-http webhook url returned nil")
	}
}

func TestWebhookPostsOnce(t *testing.T) {
	s := newWorkerStore(t)
	runID := seedRun(t, s)

	var posts atomic.Int32
	var key atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		posts.Add(1)
		key.Store(r.Header.Get("Idempotency-Key"))
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)

	payload := []byte(fmt.Sprintf(`{"webhook_url":%q}`, srv.URL))
	ctx := context.Background()
	if err := execute(ctx, s, runID, payload); err != nil {
		t.Fatal(err)
	}
	if err := execute(ctx, s, runID, payload); err != nil {
		t.Fatal(err)
	}
	if got := posts.Load(); got != 1 {
		t.Fatalf("posts = %d, want 1", got)
	}
	if got, _ := key.Load().(string); got != fmt.Sprintf("%d", runID) {
		t.Fatalf("Idempotency-Key = %q, want %d", got, runID)
	}
}

func TestWebhookRetriesThenStops(t *testing.T) {
	s := newWorkerStore(t)
	runID := seedRun(t, s)

	var posts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := posts.Add(1)
		if n == 1 {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	payload := []byte(fmt.Sprintf(`{"webhook_url":%q}`, srv.URL))
	ctx := context.Background()
	if err := execute(ctx, s, runID, payload); err == nil {
		t.Fatal("first POST should fail")
	}
	if err := execute(ctx, s, runID, payload); err != nil {
		t.Fatal(err)
	}
	if err := execute(ctx, s, runID, payload); err != nil {
		t.Fatal(err)
	}
	if got := posts.Load(); got != 2 {
		t.Fatalf("posts = %d, want 2", got)
	}
}

func TestWebhookConflictCountsAsDelivered(t *testing.T) {
	s := newWorkerStore(t)
	runID := seedRun(t, s)

	var posts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		posts.Add(1)
		w.WriteHeader(http.StatusConflict)
	}))
	t.Cleanup(srv.Close)

	payload := []byte(fmt.Sprintf(`{"webhook_url":%q}`, srv.URL))
	ctx := context.Background()
	if err := execute(ctx, s, runID, payload); err != nil {
		t.Fatal(err)
	}
	if err := execute(ctx, s, runID, payload); err != nil {
		t.Fatal(err)
	}
	if got := posts.Load(); got != 1 {
		t.Fatalf("posts = %d, want 1", got)
	}
}

func newWorkerStore(t *testing.T) *store.Store {
	t.Helper()
	dsn := os.Getenv("PACER_TEST_DATABASE_URL")
	if dsn == "" {
		dsn = store.DefaultDevDSN
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s, err := store.New(ctx, dsn)
	if err != nil {
		t.Skipf("postgres not reachable at %s: %v", dsn, err)
	}
	t.Cleanup(s.Close)
	unlock, err := s.TruncateForTest(ctx)
	if err != nil {
		t.Fatalf("truncate: %v", err)
	}
	t.Cleanup(unlock)
	return s
}

func seedRun(t *testing.T, s *store.Store) job.RunID {
	t.Helper()
	ctx := context.Background()
	sched, err := job.ParseSchedule("@every 30s")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Microsecond)
	if _, err := s.CreateJob(ctx, job.Job{
		TenantID:    "tenant-1",
		Name:        "webhook",
		Schedule:    sched,
		Payload:     []byte(`{}`),
		Enabled:     true,
		MaxAttempts: 3,
		NextRunAt:   now,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.MaterializeDueRuns(ctx, now, 10); err != nil {
		t.Fatal(err)
	}
	runs, err := s.ClaimRuns(ctx, "worker-test", time.Minute, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 1 {
		t.Fatalf("claimed %d runs, want 1", len(runs))
	}
	return runs[0].ID
}
