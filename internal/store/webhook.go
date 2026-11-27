package store

import (
	"context"
	"fmt"

	"github.com/PrathamPeriwal/orbit/internal/job"
)

// ReserveWebhookDelivery records that runID is about to be posted to url,
// or reports that it already was.
//
// delivered=true means a previous attempt finished the POST and marked the
// row, and the caller must not POST again. delivered=false means the caller
// should POST and then call MarkWebhookDelivered. A crash in between leaves
// delivered_at NULL, so the next attempt POSTs again with the same run id
// as its Idempotency-Key -- at-least-once to the receiver, once in this
// table after the first success is recorded.
func (s *Store) ReserveWebhookDelivery(ctx context.Context, runID job.RunID, url string) (delivered bool, err error) {
	// ON CONFLICT DO UPDATE ... RETURNING is what makes both the insert
	// and the "row already exists" paths return the current delivered_at.
	// A bare ON CONFLICT DO NOTHING would return no row on the second call.
	// Setting url to itself is a no-op write; the point is to lock in a
	// row we can read back.
	err = s.pool.QueryRow(ctx, `
		INSERT INTO webhook_deliveries (run_id, url)
		VALUES ($1, $2)
		ON CONFLICT (run_id) DO UPDATE SET url = webhook_deliveries.url
		RETURNING delivered_at IS NOT NULL`,
		runID, url,
	).Scan(&delivered)
	if err != nil {
		return false, fmt.Errorf("store: reserve webhook delivery %d: %w", runID, err)
	}
	return delivered, nil
}

// MarkWebhookDelivered records that the POST for runID succeeded, so a
// later retry of the same run skips the network call.
func (s *Store) MarkWebhookDelivered(ctx context.Context, runID job.RunID) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE webhook_deliveries
		SET delivered_at = COALESCE(delivered_at, now())
		WHERE run_id = $1`,
		runID,
	)
	if err != nil {
		return fmt.Errorf("store: mark webhook delivered %d: %w", runID, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("store: mark webhook delivered %d: no reserved row", runID)
	}
	return nil
}
