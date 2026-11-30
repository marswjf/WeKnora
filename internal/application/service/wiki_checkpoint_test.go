package service

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Tencent/WeKnora/internal/agent"
	"github.com/Tencent/WeKnora/internal/models/chat"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestWikiCheckpointSurvivesNewContextAndRejectsChangedSource(t *testing.T) {
	t.Setenv("WEKNORA_WIKI_CHECKPOINT_DIR", t.TempDir())
	ctx := wikiCheckpointContext(context.Background(), []any{10000, "doc", 1, "source", "model"})
	if err := saveWikiCheckpoint(ctx, "batch0", map[string]string{"content": "完成"}); err != nil {
		t.Fatal(err)
	}
	restarted := wikiCheckpointContext(context.Background(), []any{10000, "doc", 1, "source", "model"})
	var got map[string]string
	if !loadWikiCheckpoint(restarted, "batch0", &got) || got["content"] != "完成" {
		t.Fatal("lost completed batch after restart")
	}
	if !wikiMadeCheckpointProgress(ctx) || wikiMadeCheckpointProgress(restarted) {
		t.Fatal("cached results incorrectly replenish progress budget")
	}
	for _, identity := range [][]any{{10001, "doc", 1, "source", "model"}, {10000, "doc", 2, "source", "model"}, {10000, "doc", 1, "changed", "model"}, {10000, "doc", 1, "source", "other-model"}} {
		if loadWikiCheckpoint(wikiCheckpointContext(context.Background(), identity), "batch0", &got) {
			t.Fatal("cross-tenant/attempt/source/model checkpoint reuse")
		}
	}
	if err := os.WriteFile(wikiCheckpointPath(ctx, "batch0"), []byte("{truncated"), 0600); err != nil {
		t.Fatal(err)
	}
	if loadWikiCheckpoint(ctx, "batch0", &got) {
		t.Fatal("corrupt checkpoint accepted")
	}
}

type recoveryCitationChat struct {
	calls  atomic.Int64
	broken atomic.Bool
}

func (m *recoveryCitationChat) Chat(_ context.Context, msgs []chat.Message, _ *chat.ChatOptions) (*types.ChatResponse, error) {
	m.calls.Add(1)
	if m.broken.Load() && strings.Contains(msgs[0].Content, "FAIL_BATCH") {
		return &types.ChatResponse{Content: `{"citations":{}错误}`}, nil
	}
	return &types.ChatResponse{Content: `{"citations":{"concept/a":["c000"]},"new_slugs":[]}`}, nil
}
func (*recoveryCitationChat) ChatStream(context.Context, []chat.Message, *chat.ChatOptions) (<-chan types.StreamResponse, error) {
	return nil, nil
}
func (*recoveryCitationChat) GetModelID() string   { return "citation-test" }
func (*recoveryCitationChat) GetModelName() string { return "citation-test" }

func TestWikiCitationFailurePropagatesAndOnlyFailedBatchResumes(t *testing.T) {
	t.Setenv("WEKNORA_WIKI_CHECKPOINT_DIR", t.TempDir())
	ctx := wikiCheckpointContext(context.Background(), "citation-document")
	m := &recoveryCitationChat{}
	m.broken.Store(true)
	chunks := []*types.Chunk{{ID: "good", Content: strings.Repeat("正文", 5500)}, {ID: "bad", Content: "FAIL_BATCH" + strings.Repeat("正文", 5500)}}
	svc := &wikiIngestService{}
	citations, _, n, err := svc.classifyChunkCitations(ctx, m, "<candidate slug=\"concept/a\">A</candidate>", chunks, "Chinese", nil)
	if err == nil || n != 2 || len(citations["concept/a"]) != 1 || m.calls.Load() != int64(wikiJSONMaxAttempts+1) {
		t.Fatalf("batch failure swallowed or completed peer lost: n=%d calls=%d err=%v citations=%v", n, m.calls.Load(), err, citations)
	}
	m.broken.Store(false)
	restarted := &wikiIngestService{}
	citations, _, _, err = restarted.classifyChunkCitations(wikiCheckpointContext(context.Background(), "citation-document"), m, "<candidate slug=\"concept/a\">A</candidate>", chunks, "Chinese", nil)
	if err != nil || m.calls.Load() != int64(wikiJSONMaxAttempts+2) || len(citations["concept/a"]) != 2 {
		t.Fatalf("successful batch rerun after restart: calls=%d err=%v citations=%v", m.calls.Load(), err, citations)
	}
}

func TestWikiProgressYieldDoesNotSpendFailureBudget(t *testing.T) {
	repo := &wikiPendingRepoForCleanupTest{incrErr: errors.New("failure budget should not be incremented")}
	svc := &wikiIngestService{pendingRepo: repo}
	if err := svc.requeueFailedOps(context.Background(), WikiIngestPayload{}, []WikiPendingOp{{dbID: 1, KnowledgeID: "doc", checkpointYield: true}}); err != nil {
		t.Fatal(err)
	}
}

func TestWikiSlugLockDoesNotDeleteSuccessorAndFailsClosed(t *testing.T) {
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr(), MaxRetries: -1})
	defer client.Close()
	svc := &wikiIngestService{redisClient: client}
	called := false
	_, err := svc.withSlugLock(context.Background(), "kb", "slug", func(context.Context) error {
		called = true
		return server.Set(wikiSlugLockPrefix+"kb:slug", "successor")
	})
	if err != nil || !called {
		t.Fatal(err)
	}
	if v, err := server.Get(wikiSlugLockPrefix + "kb:slug"); err != nil || v != "successor" {
		t.Fatal("deleted another owner's lease", err)
	}
	server.Close()
	called = false
	_, err = svc.withSlugLock(context.Background(), "kb", "other", func(context.Context) error { called = true; return nil })
	if err == nil || called {
		t.Fatal("Redis error allowed unlocked page mutation")
	}
}

func TestWikiStructuredJSONRetriesAndResumesWithoutAnotherModelCall(t *testing.T) {
	t.Setenv("WEKNORA_WIKI_CHECKPOINT_DIR", t.TempDir())
	ctx := wikiCheckpointContext(context.Background(), "test-doc-v1")
	m := &scriptedTemplateChatModel{responses: []*types.ChatResponse{{Content: `{"citations":{},"new_slugs":[{"details":"指出"过去5年""}]}`}, {Content: `{"citations":{},"new_slugs":[]}`}}}
	svc := &wikiIngestService{}
	data := map[string]string{"CandidateSlugs": "x", "ChunksXML": "x", "Language": "Chinese"}
	result, err := svc.generateWithTemplateResult(ctx, m, agent.WikiChunkCitationPrompt, data)
	if err != nil || !strings.Contains(result.Content, "citations") || len(m.calls) != 2 {
		t.Fatalf("expected JSON resample, calls=%d err=%v", len(m.calls), err)
	}
	if !strings.Contains(m.calls[1][len(m.calls[1])-1].Content, "Fresh sample") {
		t.Fatal("JSON retry did not change upstream prompt")
	}
	restarted := wikiCheckpointContext(context.Background(), "test-doc-v1")
	if _, err = svc.generateWithTemplateResult(restarted, m, agent.WikiChunkCitationPrompt, data); err != nil || len(m.calls) != 2 {
		t.Fatal("completed batch was called again", err)
	}
}

func TestWikiInvalidJSONIsNeverCheckpointed(t *testing.T) {
	t.Setenv("WEKNORA_WIKI_CHECKPOINT_DIR", t.TempDir())
	ctx := wikiCheckpointContext(context.Background(), "bad-doc")
	m := &scriptedTemplateChatModel{responses: []*types.ChatResponse{{Content: `{"citations": "wrong"}`}, {Content: `{"citations": "wrong"}`}, {Content: `{"citations": "wrong"}`}}}
	svc := &wikiIngestService{}
	if _, err := svc.generateWithTemplateResult(ctx, m, agent.WikiChunkCitationPrompt, map[string]string{}); err == nil {
		t.Fatal("invalid schema swallowed")
	}
	if len(m.calls) != wikiJSONMaxAttempts {
		t.Fatalf("unbounded or missing JSON retry: %d", len(m.calls))
	}
}
