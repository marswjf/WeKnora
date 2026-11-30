package service

import (
	"context"
	"encoding/json"
	"sort"

	"github.com/Tencent/WeKnora/internal/types"
)

const wikiReceiptsMetadataKey = "weknora_resilience_receipts_v1"

type wikiReceiptContextKey struct{}

// A contribution receipt is independent of the page's rendered body. Linking
// and another document's merge must not invalidate a completed contribution.
func wikiContributionReceipts(model string, updates []SlugUpdate, attempts map[string]int, instructions string) map[string]string {
	grouped := map[string][]string{}
	additions := map[string]bool{}
	for _, u := range updates {
		if u.KnowledgeID == "" {
			continue
		}
		raw, _ := json.Marshal(u)
		grouped[u.KnowledgeID] = append(grouped[u.KnowledgeID], string(raw))
		if u.Type == "summary" || u.Type == types.WikiPageTypeEntity || u.Type == types.WikiPageTypeConcept {
			additions[u.KnowledgeID] = true
		}
	}
	out := map[string]string{}
	for id, values := range grouped {
		if !additions[id] {
			continue
		} // retract-only work keeps its original checkpoint path
		sort.Strings(values)
		out[id] = wikiCheckpointDigest([]any{"contribution-v1", id, attempts[id], model, instructions, values})
	}
	return out
}

func wikiPageHasReceipts(page *types.WikiPage, expected map[string]string) bool {
	if page == nil || len(expected) == 0 {
		return false
	}
	var meta map[string]json.RawMessage
	if json.Unmarshal(page.PageMetadata, &meta) != nil {
		return false
	}
	var actual map[string]string
	if json.Unmarshal(meta[wikiReceiptsMetadataKey], &actual) != nil {
		return false
	}
	for id, digest := range expected {
		if actual[id] != digest {
			return false
		}
		found := false
		for _, ref := range page.SourceRefs {
			if ref == id {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func stampWikiReceiptFromContext(ctx context.Context, page *types.WikiPage) error {
	expected, _ := ctx.Value(wikiReceiptContextKey{}).(map[string]string)
	if len(expected) == 0 {
		return nil
	}
	var meta map[string]json.RawMessage
	if len(page.PageMetadata) > 0 {
		if err := json.Unmarshal(page.PageMetadata, &meta); err != nil {
			return err
		}
	}
	if meta == nil {
		meta = map[string]json.RawMessage{}
	}
	actual := map[string]string{}
	_ = json.Unmarshal(meta[wikiReceiptsMetadataKey], &actual)
	if actual == nil {
		actual = map[string]string{}
	}
	for id, digest := range expected {
		actual[id] = digest
	}
	value, err := json.Marshal(actual)
	if err != nil {
		return err
	}
	meta[wikiReceiptsMetadataKey] = value
	value, err = json.Marshal(meta)
	if err != nil {
		return err
	}
	page.PageMetadata = types.JSON(value)
	return nil
}

// Human/agent edits or revision reverts invalidate automatic-ingest receipts.
func clearWikiContributionReceipts(page *types.WikiPage) {
	var meta map[string]json.RawMessage
	if json.Unmarshal(page.PageMetadata, &meta) != nil {
		return
	}
	if _, ok := meta[wikiReceiptsMetadataKey]; !ok {
		return
	}
	delete(meta, wikiReceiptsMetadataKey)
	raw, err := json.Marshal(meta)
	if err == nil {
		page.PageMetadata = types.JSON(raw)
	}
}
