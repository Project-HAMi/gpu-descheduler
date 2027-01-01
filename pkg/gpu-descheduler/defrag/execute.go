package defrag

import (
	"context"
	"errors"
	"fmt"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	placementv1 "gpu-descheduler/pkg/gpu-descheduler/api/v1"
	"gpu-descheduler/pkg/gpu-descheduler/planner"
	"gpu-descheduler/pkg/gpu-descheduler/snapshot"
)

const (
	// PlanLabel is on every placement of auto-defrag.
	PlanLabel = "hami.io/defrag-plan"
	// blockedLabel holds the UID of the Pod a placement makes room for.
	blockedLabel = "hami.io/defrag-blocked"
	// moveTimeout is how long a replacement may wait for its GPU, and after that
	// again to run.
	moveTimeout = 5 * time.Minute
)

// errMoving ends a run while a Pod is being moved.
var errMoving = errors.New("a move is not finished")

// history is what the placements tell about earlier moves. Nothing else keeps
// it, so a new leader goes on where the old one stopped.
type history struct {
	moves   map[types.UID]int    // per blocked Pod, since the cooldown
	stopped map[types.UID]string // why no more Pods move for a blocked Pod
	failed  map[types.UID]bool   // a move for the blocked Pod failed
}

func (r *Runner) history(ctx context.Context, now time.Time) (history, error) {
	h := history{map[types.UID]int{}, map[types.UID]string{}, map[types.UID]bool{}}
	if r.Config.Mode != ModeExecute {
		return h, nil
	}
	var placements placementv1.HamiPodPlacementList
	if err := r.Client.List(ctx, &placements, client.HasLabels{blockedLabel}); err != nil {
		return h, fmt.Errorf("list placements: %w", err)
	}
	for _, pl := range placements.Items {
		// Anyone who may create placements can set the label. One without a limit
		// would hold up auto-defrag forever.
		if ttl := pl.Spec.TTLSeconds; ttl == 0 || ttl > int64(moveTimeout.Seconds()) {
			continue
		}
		blocked, failure := types.UID(pl.Labels[blockedLabel]), ""
		switch pl.Status.Phase {
		case "Completed":
		case "Failed":
			failure = pl.Status.Message
		default:
			// A Pod that is stuck terminating never gets evictedAt, so the wait
			// must end without it.
			since := pl.CreationTimestamp.Time
			failure = "the move does not finish"
			if at := pl.Status.EvictedAt; at != nil {
				since, failure = at.Time, "the replacement does not run"
			}
			if now.Sub(since) < 2*moveTimeout {
				return h, errMoving
			}
		}
		last := pl.CreationTimestamp.Time
		for _, at := range []*metav1.Time{pl.Status.ConsumedAt, pl.Status.EvictedAt} {
			if at != nil && at.After(last) {
				last = at.Time
			}
		}
		// A move can fail as late as this after its last step.
		if now.Sub(last) >= 2*moveTimeout+r.Config.Cooldown.Duration {
			continue
		}
		h.moves[blocked]++
		if failure != "" {
			h.failed[blocked] = true
			h.stopped[blocked] = fmt.Sprintf("placement %s/%s failed: %s", pl.Namespace, pl.Name, failure)
		} else if h.stopped[blocked] == "" && h.moves[blocked] >= r.Config.MaxMovesPerPlan {
			h.stopped[blocked] = "it is still blocked after the moves"
		}
	}
	return h, nil
}

// move starts the first move of the first plan that may still finish. The next
// run plans the rest again, so every eviction follows a check of the current state.
func (r *Runner) move(ctx context.Context, s *snapshot.Snapshot, plans []planner.Plan, ids []Plan, h history, reservations bool) error {
	for i, plan := range plans {
		if h.moves[plan.Blocked.UID]+len(plan.Moves) > r.Config.MaxMovesPerPlan {
			continue
		}
		move := plan.Moves[0]
		pl, err := NewPlacement(ctx, r.KubeClient, move.Pod, ids[i].ID, s.Nodes[plan.Node].GPUs[move.To].Index, moveTimeout)
		if err != nil {
			return err
		}
		pl.Labels[blockedLabel] = string(plan.Blocked.UID)
		if reservations {
			// Before the eviction, the controller does the same for the target.
			if refusal, err := r.reserveFreed(ctx, plan); err != nil {
				return err
			} else if refusal != nil {
				klog.InfoS("Auto-defrag skips a plan", "blocked", klog.KObj(plan.Blocked), "reason", refusal.Error())
				continue
			}
		}
		if err := r.Client.Create(ctx, pl); err != nil {
			return fmt.Errorf("create the placement: %w", err)
		}
		klog.InfoS("Auto-defrag moves a Pod", "pod", klog.KObj(move.Pod), "blocked", klog.KObj(plan.Blocked), "placement", klog.KObj(pl))
		// The next run must see it, or it would move another Pod.
		return wait.PollUntilContextCancel(ctx, 100*time.Millisecond, true, func(ctx context.Context) (bool, error) {
			err := r.Client.Get(ctx, client.ObjectKeyFromObject(pl), &placementv1.HamiPodPlacement{})
			return err == nil, client.IgnoreNotFound(err)
		})
	}
	return nil
}
