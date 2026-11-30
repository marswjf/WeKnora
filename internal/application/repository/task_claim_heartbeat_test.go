package repository

import (
	"context"
	"testing"
	"time"

	"github.com/Tencent/WeKnora/internal/types"
)

func TestClaimHeartbeatRefreshesOnlyOwnedRows(t *testing.T) {
	db := setupTaskQueueTestDB(t)
	old := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Microsecond)
	row := &types.TaskPendingOp{ID: 1}
	if err := db.Exec("INSERT INTO task_pending_ops(id,tenant_id,task_type,scope,scope_id,op,dedup_key,payload,claimed_at,enqueued_at) VALUES(1,10000,'wiki:ingest','knowledge_base','kb','ingest','doc','{}',?,?)", old, old).Error; err != nil {
		t.Fatal(err)
	}
	repo := &taskPendingOpsRepository{db: db}
	ctx := context.Background()
	stamps, err := repo.SnapshotClaimTimes(ctx, []int64{row.ID})
	if err != nil {
		t.Fatal(err)
	}
	renewed, err := repo.RenewClaimTimes(ctx, stamps)
	if err != nil {
		t.Fatal(err)
	}
	if !renewed[row.ID].After(old) {
		t.Fatal("claim not refreshed")
	}
	if _, err = repo.RenewClaimTimes(ctx, stamps); err == nil {
		t.Fatal("obsolete owner stamp renewed successor claim")
	}
	var actual struct{ ClaimedAt *time.Time }
	if err = db.Model(&types.TaskPendingOp{}).Select("claimed_at").Where("id = ?", row.ID).Take(&actual).Error; err != nil {
		t.Fatal(err)
	}
	if !actual.ClaimedAt.Equal(renewed[row.ID]) {
		t.Fatal("rejected stale renew modified claim")
	}
}
