package postgres

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/pbsav/webhook-delivery-service/internal/domain"
)

func TestHistoryMigrationBackfillsActiveClaimIntegration(t *testing.T) {
	r, pool, ctx := testRepository(t)
	event := createTask(t, ctx, r, "upgrade-active", 3)
	claim := claimTask(t, ctx, r)
	for _, name := range []string{"000003_manual_retries.down.sql", "000002_delivery_attempts.down.sql", "000002_delivery_attempts.up.sql", "000003_manual_retries.up.sql"} {
		sql, err := os.ReadFile(filepath.Join("..", "..", "..", "migrations", name))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, string(sql)); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	items, err := r.ListAttempts(ctx, event.ID, 20, 0)
	if err != nil || len(items) != 1 || items[0].Outcome != "processing" || items[0].Number != 1 {
		t.Fatalf("active claim lost: %+v %v", items, err)
	}
	if _, err := r.CompleteAttempt(ctx, event.ID, *claim.ClaimToken, domain.AttemptResult{Delivered: true}); err != nil {
		t.Fatal(err)
	}
	items, err = r.ListAttempts(ctx, event.ID, 20, 0)
	if err != nil || len(items) != 1 || items[0].Outcome != "delivered" {
		t.Fatalf("backfilled claim did not finish: %+v %v", items, err)
	}
}
