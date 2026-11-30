package service

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/Tencent/WeKnora/internal/agent"
	"github.com/Tencent/WeKnora/internal/types"
)

func TestWikiReceiptSurvivesLinksAndOtherDocument(t *testing.T) {
	page := &types.WikiPage{Content: "原文", SourceRefs: types.StringArray{"doc-a", "doc-b"}, PageMetadata: types.JSON(`{"custom":"keep"}`)}
	a := map[string]string{"doc-a": "digest-a"}
	b := map[string]string{"doc-b": "digest-b"}
	if err := stampWikiReceiptFromContext(context.WithValue(context.Background(), wikiReceiptContextKey{}, a), page); err != nil {
		t.Fatal(err)
	}
	page.Content = "[[concept/link|原文]]\n另一份文档的补充"
	if err := stampWikiReceiptFromContext(context.WithValue(context.Background(), wikiReceiptContextKey{}, b), page); err != nil {
		t.Fatal(err)
	}
	if !wikiPageHasReceipts(page, a) || !wikiPageHasReceipts(page, b) {
		t.Fatal("legitimate page update invalidated completed contribution")
	}
	if wikiPageHasReceipts(page, map[string]string{"doc-a": "changed-source"}) {
		t.Fatal("changed contribution reused")
	}
	var meta map[string]any
	_ = json.Unmarshal(page.PageMetadata, &meta)
	if meta["custom"] != "keep" {
		t.Fatal("lost unrelated metadata")
	}
	page.SourceRefs = types.StringArray{"doc-b"}
	if wikiPageHasReceipts(page, a) {
		t.Fatal("retracted source reused")
	}
	clearWikiContributionReceipts(page)
	if wikiPageHasReceipts(page, b) {
		t.Fatal("manual edit retained stale receipt")
	}
}

func TestWikiContributionIdentityIgnoresBatchOrder(t *testing.T) {
	a := SlugUpdate{KnowledgeID: "doc", SourceRef: "doc", Type: types.WikiPageTypeConcept, Slug: "concept/a"}
	b := a
	b.Item.Name = "B"
	one := wikiContributionReceipts("model", []SlugUpdate{a, b}, map[string]int{"doc": 1}, "rules")
	two := wikiContributionReceipts("model", []SlugUpdate{b, a}, map[string]int{"doc": 1}, "rules")
	if one["doc"] != two["doc"] {
		t.Fatal("batch order changed receipt")
	}
	if one["doc"] == wikiContributionReceipts("model", []SlugUpdate{a, b}, map[string]int{"doc": 2}, "rules")["doc"] {
		t.Fatal("new parse attempt reused receipt")
	}
}

func TestWikiThirdJSONSampleCanRecover(t *testing.T) {
	m := &scriptedTemplateChatModel{responses: []*types.ChatResponse{{Content: `{"citations":{}错误}`}, {Content: `{"citations":{}错误}`}, {Content: `{"citations":{},"new_slugs":[]}`}}}
	s := &wikiIngestService{}
	_, err := s.generateWithTemplateResult(context.Background(), m, agent.WikiChunkCitationPrompt, map[string]string{})
	if err != nil || len(m.calls) != 3 {
		t.Fatalf("third JSON sample not used: calls=%d err=%v", len(m.calls), err)
	}
}
