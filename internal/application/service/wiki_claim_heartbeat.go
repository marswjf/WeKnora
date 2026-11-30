package service

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Tencent/WeKnora/internal/logger"
)

type wikiClaimLostKey struct{}

func wikiClaimLost(ctx context.Context) bool {
	state, _ := ctx.Value(wikiClaimLostKey{}).(*atomic.Bool)
	return state != nil && state.Load()
}

type wikiClaimRenewer interface {
	SnapshotClaimTimes(context.Context, []int64) (map[int64]time.Time, error)
	RenewClaimTimes(context.Context, map[int64]time.Time) (map[int64]time.Time, error)
}

// Active claims remain fresh during a long task; abandoned claims retain the
// existing 90-minute recovery window. Each renew compares the ownership stamp.
func (s *wikiIngestService) renewWikiClaims(ctx context.Context, ids []int64) (context.Context, func(), error) {
	repo, ok := s.pendingRepo.(wikiClaimRenewer)
	if !ok {
		return ctx, func() {}, nil
	} // test/legacy implementations
	stamps, err := repo.SnapshotClaimTimes(ctx, ids)
	if err != nil {
		return ctx, func() {}, fmt.Errorf("snapshot Wiki claims: %w", err)
	}
	child, cancel := context.WithCancel(ctx)
	lost := new(atomic.Bool)
	child = context.WithValue(child, wikiClaimLostKey{}, lost)
	stop := make(chan struct{})
	done := make(chan struct{})
	var once sync.Once
	go func() {
		defer close(done)
		ticker := time.NewTicker(time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-child.Done():
				return
			case <-ticker.C:
				renewCtx, c := context.WithTimeout(child, 10*time.Second)
				next, err := repo.RenewClaimTimes(renewCtx, stamps)
				c()
				if err != nil {
					if child.Err() != nil {
						return
					}
					lost.Store(true)
					logger.Warnf(child, "wiki ingest: claim heartbeat lost, stopping batch: %v", err)
					cancel()
					return
				}
				stamps = next
			}
		}
	}()
	cleanup := func() { once.Do(func() { close(stop); cancel(); <-done }) }
	return child, cleanup, nil
}
