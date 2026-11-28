package election

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

func TestResignHandsOffLeadership(t *testing.T) {
	endpoints := []string{"localhost:2379"}
	if v := os.Getenv("ORBIT_TEST_ETCD_ENDPOINTS"); v != "" {
		endpoints = strings.Split(v, ",")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	key := fmt.Sprintf("/orbit/election-test/%d/", time.Now().UnixNano())
	a, err := New(ctx, endpoints, key, 10*time.Second)
	if err != nil {
		t.Skipf("etcd not reachable at %v (start it: docker compose -f deploy/compose/docker-compose.yml up -d etcd): %v", endpoints, err)
	}
	t.Cleanup(func() { a.Close() })

	b, err := New(ctx, endpoints, key, 10*time.Second)
	if err != nil {
		t.Fatalf("second session: %v", err)
	}
	t.Cleanup(func() { b.Close() })

	if err := a.Campaign(ctx, "node-a"); err != nil {
		t.Fatalf("campaign a: %v", err)
	}

	elected := make(chan error, 1)
	go func() {
		elected <- b.Campaign(ctx, "node-b")
	}()

	select {
	case err := <-elected:
		t.Fatalf("follower became leader while the holder had not resigned: %v", err)
	case <-time.After(500 * time.Millisecond):
	}

	if err := a.Resign(ctx); err != nil {
		t.Fatalf("resign: %v", err)
	}

	select {
	case err := <-elected:
		if err != nil {
			t.Fatalf("campaign b: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("standby was not elected after resign")
	}
}
