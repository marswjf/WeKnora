package service

import (
	"context"
	"testing"

	"github.com/Tencent/WeKnora/internal/types"
	"github.com/alicebob/miniredis/v2"
	"github.com/hibiken/asynq"
	"github.com/stretchr/testify/require"
)

func TestWikiUpgradeReceiptsRespectRowGuard(t *testing.T) {
	for _, refused := range []bool{false, true} {
		name := "正常写入"
		if refused {
			name = "表格保护拒绝写入"
		}
		t.Run(name, func(t *testing.T) {
			stored := ledger("PMP", "张三", "李四", "王五", "赵六", "钱七")
			pageSvc, _ := newWikiWriteGuardStore(t, stored)
			rewritten := stored + "\n新增说明。"
			if refused {
				rewritten = ledger("PMP", "张三")
			}
			model := &templateCaptureChatModel{response: rewritten}
			svc := &wikiIngestService{wikiService: pageSvc, knowledgeSvc: liveKnowledgeStub{}}
			updates := []SlugUpdate{{Slug: "entity/pmp", Type: types.WikiPageTypeEntity, KnowledgeID: "k-row-guard", SourceRef: "k-row-guard", DocTitle: "证书台账", Item: extractedItem{Name: "PMP", Description: "持证人员明细"}}}
			receipts := wikiContributionReceipts("model", updates, map[string]int{"k-row-guard": 1}, "")
			ctx := context.WithValue(context.Background(), wikiReceiptContextKey{}, receipts)
			batch := &WikiBatchContext{SlugTitleMany: func(context.Context, []string) map[string]string { return nil }}
			_, _, _, deferred, err := svc.reduceSlugUpdates(ctx, model, "kb-row-guard", "entity/pmp", updates, 1, batch, nil)
			require.NoError(t, err)
			require.Equal(t, refused, deferred)
			page, err := pageSvc.GetPageBySlug(ctx, "kb-row-guard", "entity/pmp")
			require.NoError(t, err)
			require.Equal(t, !refused, wikiPageHasReceipts(page, receipts), "贡献凭据必须与正文是否实际写入一致")
			if refused {
				require.Equal(t, stored, page.Content)
			}
		})
	}
}

func TestWikiUpgradeFollowUpBudget(t *testing.T) {
	for _, recheck := range []bool{false, true} {
		server := miniredis.RunT(t)
		client := asynq.NewClient(asynq.RedisClientOpt{Addr: server.Addr()})
		inspector := asynq.NewInspector(asynq.RedisClientOpt{Addr: server.Addr()})
		t.Cleanup(func() { _ = client.Close(); _ = inspector.Close() })
		svc, _ := newFollowUpTestService(t, 20)
		svc.task = client
		payload := WikiIngestPayload{KnowledgeBaseID: "kb-1"}
		if recheck {
			require.True(t, svc.scheduleFollowUpRecheck(context.Background(), payload))
		} else {
			require.True(t, svc.scheduleFollowUp(context.Background(), payload, wikiFollowUpDelay, 10, 4, false))
		}
		tasks, err := inspector.ListScheduledTasks(types.QueueWiki)
		require.NoError(t, err)
		require.NotEmpty(t, tasks)
		for _, task := range tasks {
			require.Equal(t, WikiIngestTaskTimeout, task.Timeout)
		}
	}
}
