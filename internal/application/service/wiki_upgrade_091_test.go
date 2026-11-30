package service

import (
	"context"
	"testing"

	"github.com/Tencent/WeKnora/internal/types"
	"github.com/alicebob/miniredis/v2"
	"github.com/hibiken/asynq"
	"github.com/stretchr/testify/require"
)

func TestWikiUpgradeManualStartKeepsLongTaskBudget(t *testing.T) {
	db := progressTestDB(t)
	seedProgressDocument(t, db, "manual-budget", true)
	addProgressSpan(t, db, "manual-budget", 1, types.StageDocReader, types.SpanStatusDone)
	addProgressPending(t, db, "manual-budget", 1)
	server := miniredis.RunT(t)
	client := asynq.NewClient(asynq.RedisClientOpt{Addr: server.Addr()})
	inspector := asynq.NewInspector(asynq.RedisClientOpt{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close(); _ = inspector.Close() })
	svc := NewDocumentProgressService(db, client)
	result, err := svc.StartWiki(context.Background(), DocumentWikiStartRequest{KnowledgeID: "manual-budget", Count: 1})
	require.NoError(t, err)
	require.Equal(t, 1, result.Started)
	tasks, err := inspector.ListPendingTasks(types.QueueWiki)
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	require.Equal(t, WikiIngestTaskTimeout, tasks[0].Timeout)
}
