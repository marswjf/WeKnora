package container

import (
	"testing"
	"time"

	"github.com/Tencent/WeKnora/internal/application/service"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/hibiken/asynq"
	"github.com/stretchr/testify/require"
)

func TestPendingWikiRecoveryBudget(t *testing.T) {
	for _, tc := range []struct {
		taskType string
		timeout time.Duration
	}{
		{types.TypeWikiIngest, 6 * time.Hour},
		{types.TypeWikiFinalize, 2 * time.Hour},
	} {
		t.Run(tc.taskType, func(t *testing.T) {
			var timeout time.Duration
			for _, opt := range pendingWikiRecoveryOptions(pendingWikiScope{TaskType: tc.taskType, ScopeID: "kb"}) {
				if opt.Type() == asynq.TimeoutOpt {
					timeout = opt.Value().(time.Duration)
				}
			}
			require.Equal(t, tc.timeout, timeout)
			if tc.taskType == types.TypeWikiIngest {
				require.Equal(t, service.WikiIngestTaskTimeout, timeout)
			}
		})
	}
}
