package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"
)

// Checkpoints live on the configured persistent volume. The digest includes
// tenant, document, parse attempt, source content, model and instructions.
// A reparse or edited source cannot reuse a previous run's answers.
type wikiCheckpointKey struct{}
type wikiCheckpointScope struct {
	Root     string
	Digest   string
	Progress *atomic.Int64
}

var errWikiCheckpointYield = errors.New("Wiki time slice completed with durable progress")

func wikiMadeCheckpointProgress(ctx context.Context) bool {
	scope, ok := ctx.Value(wikiCheckpointKey{}).(wikiCheckpointScope)
	return ok && scope.Progress != nil && scope.Progress.Load() > 0
}

func wikiCheckpointDigest(value any) string {
	data, _ := json.Marshal(value)
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func wikiCheckpointContext(ctx context.Context, identity any) context.Context {
	root := os.Getenv("WEKNORA_WIKI_CHECKPOINT_DIR")
	if root == "" {
		return ctx
	}
	data, err := json.Marshal(identity)
	if err != nil {
		return ctx
	}
	sum := sha256.Sum256(data)
	return context.WithValue(ctx, wikiCheckpointKey{}, wikiCheckpointScope{root, hex.EncodeToString(sum[:]), new(atomic.Int64)})
}

func wikiCheckpointPath(ctx context.Context, key string) string {
	scope, ok := ctx.Value(wikiCheckpointKey{}).(wikiCheckpointScope)
	if !ok {
		return ""
	}
	sum := sha256.Sum256([]byte(key))
	return filepath.Join(scope.Root, scope.Digest, hex.EncodeToString(sum[:])+".json")
}

func loadWikiCheckpoint(ctx context.Context, key string, target any) bool {
	path := wikiCheckpointPath(ctx, key)
	if path == "" {
		return false
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return false
	}
	// A torn/corrupt file is a cache miss, never a successful result.
	return json.Unmarshal(data, target) == nil
}

func saveWikiCheckpoint(ctx context.Context, key string, value any) error {
	path := wikiCheckpointPath(ctx, key)
	if path == "" {
		return nil
	}
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err = os.MkdirAll(dir, 0700); err != nil {
		return fmt.Errorf("wiki checkpoint mkdir: %w", err)
	}
	f, err := os.CreateTemp(dir, ".checkpoint-")
	if err != nil {
		return err
	}
	temp := f.Name()
	defer os.Remove(temp)
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Rename(temp, path); err != nil {
		return err
	}
	// Persist the rename as well as the file contents for power-loss recovery.
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return err
	}
	if scope, ok := ctx.Value(wikiCheckpointKey{}).(wikiCheckpointScope); ok && scope.Progress != nil {
		scope.Progress.Add(1)
	}
	return nil
}

func wikiRetryMessages(ctx context.Context, attempt int) context.Context {
	return context.WithValue(ctx, wikiJSONRetryKey{}, attempt)
}

type wikiJSONRetryKey struct{}

// Use a detached, bounded context for final span/queue bookkeeping after a
// worker's request deadline expires. The work itself retains its deadline.
func wikiDetached(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
}
