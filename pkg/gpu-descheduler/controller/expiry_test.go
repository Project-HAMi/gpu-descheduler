package controller

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	placementv1 "gpu-descheduler/pkg/gpu-descheduler/api/v1"
	"gpu-descheduler/pkg/gpu-descheduler/cache"
	clusterstate "gpu-descheduler/pkg/gpu-descheduler/cluster_state"
)

const pinKey = "nvidia.com/use-gpuuuid"

func expiring(evictPod string) *placementv1.HamiPodPlacement {
	pl := movePlacement("move", "move-1", evictPod, "web")
	pl.CreationTimestamp, pl.Spec.TTLSeconds = metav1.Now(), 60
	return pl
}

// movedPod is older than the placement.
func movedPod() *corev1.Pod {
	pod := oldPod("old", "web", time.Hour)
	pod.CreationTimestamp = metav1.NewTime(time.Now().Add(-time.Hour))
	return pod
}

func TestUnusedPlacementExpires(t *testing.T) {
	for name, tc := range map[string]struct {
		ttl     int64
		expires bool
	}{"with a TTL": {60, true}, "without": {0, false}} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				pl := expiring("")
				pl.Spec.TTLSeconds = tc.ttl
				e := newEvictionEnv(t, pl)
				time.Sleep(20 * time.Second)
				result, err := e.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "move"}})
				if wake := result.RequeueAfter == 40*time.Second; err != nil || wake != tc.expires || !e.offered("web") {
					t.Fatalf("result %+v, offered %v, error %v", result, e.offered("web"), err)
				}
				time.Sleep(40 * time.Second)
				for range 2 { // it stays expired, also after a restart and with a new TTL
					got, err := e.reconcile("move")
					if err != nil || (got.Status.Phase == "Failed" && got.Status.Reason == "Expired") != tc.expires || e.offered("web") == tc.expires || got.Status.EvictedAt != nil {
						t.Fatalf("status %+v, offered %v, error %v", got.Status, e.offered("web"), err)
					}
					restart()
					got.Spec.TTLSeconds *= 10
					if err := e.client.Update(context.Background(), got); err != nil {
						t.Fatal(err)
					}
				}
			})
		})
	}
}

func TestExpiredPlacementEvictsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pl := expiring("old")
		e := newEvictionEnv(t, pl, movedPod())
		time.Sleep(time.Minute)
		if got, err := e.reconcile("move"); err != nil || got.Status.Reason != "Expired" || len(e.evicted) != 0 {
			t.Fatalf("status %+v, %d evictions, error %v", got.Status, len(e.evicted), err)
		}
	})
}

// The TTL starts again once the old Pod is gone, and so does the cooldown of its workload.
func TestTTLWaitsForTheOldPod(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		old := movedPod()
		old.Finalizers = []string{"example.com/slow"}
		e := newEvictionEnv(t, expiring("old"), old)
		for range 2 {
			if got, err := e.reconcile("move"); err != nil || len(e.evicted) != 1 || got.Status.Phase != "EvictingOldPod" || got.Status.EvictedAt != nil || !e.offered("web") {
				t.Fatalf("status %+v, %d evictions, error %v", got.Status, len(e.evicted), err)
			}
			time.Sleep(2 * time.Minute)
		}
		if err := e.client.Get(ctx, client.ObjectKeyFromObject(old), old); err != nil {
			t.Fatal(err)
		}
		old.Finalizers = nil
		if err := e.client.Update(ctx, old); err != nil {
			t.Fatal(err)
		}
		if got, err := e.reconcile("move"); err != nil || got.Status.Phase != "Pending" || got.Status.EvictedAt == nil {
			t.Fatalf("status %+v, error %v", got.Status, err)
		}
		time.Sleep(time.Minute)
		if got, err := e.reconcile("move"); err != nil || got.Status.Reason != "Expired" || got.Status.EvictedAt == nil {
			t.Fatalf("status %+v, error %v", got.Status, err)
		}
	})
}

// An eviction that never happened must not start a cooldown.
func TestUnsentEvictionIsNotRecorded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEvictionEnv(t, expiring("old"), movedPod())
		e.refuse = apierrors.NewServiceUnavailable("later")
		if _, err := e.reconcile("move"); err == nil {
			t.Fatal("no error")
		}
		time.Sleep(time.Minute)
		if got, err := e.reconcile("move"); err != nil || got.Status.Reason != "Expired" || got.Status.EvictedAt != nil {
			t.Fatalf("status %+v, error %v", got.Status, err)
		}
	})
}

// A Pod of a scale-up can take the placement before the eviction.
func TestPlacementUsedBeforeTheEviction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEvictionEnv(t, expiring("old"), movedPod())
		e.r.readyAt.Store(time.Now().UnixNano())
		if _, err := e.reconcile("move"); err != nil {
			t.Fatal(err)
		}
		pod := run(e.use("scale-up", "web"))
		time.Sleep(webhookDelay)
		if got, err := e.reconcile("move"); err != nil || len(e.evicted) != 0 { // the Pod is not visible yet
			t.Fatalf("status %+v, %d evictions, error %v", got.Status, len(e.evicted), err)
		}
		if err := e.client.Create(context.Background(), pod); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if got, err := e.reconcile("move"); err != nil || len(e.evicted) != 0 || got.Status.Phase != "Failed" || !strings.Contains(got.Status.Message, "before Pod old was evicted") {
				t.Fatalf("status %+v, %d evictions, error %v", got.Status, len(e.evicted), err)
			}
		}
	})
}

// A TTL that is added later still frees a stuck Pod, and an edit does not undo a finished move.
func TestEditAfterThePodAppeared(t *testing.T) {
	for _, done := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			ctx := context.Background()
			pl := expiring("")
			pl.Spec.TTLSeconds = 0
			e := newEvictionEnv(t, pl)
			if _, err := e.reconcile("move"); err != nil {
				t.Fatal(err)
			}
			pod := e.use("new", "web")
			pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable}}
			if done {
				run(pod)
			}
			if err := e.client.Create(ctx, pod); err != nil {
				t.Fatal(err)
			}
			got, err := e.reconcile("move")
			if err != nil {
				t.Fatal(err)
			}
			before := got.Status.Phase
			got.Spec.TTLSeconds, got.Generation = 60, 2
			if err := e.client.Update(ctx, got); err != nil {
				t.Fatal(err)
			}
			if got, err = e.reconcile("move"); err != nil || got.Status.Phase != before {
				t.Fatalf("status %+v, error %v", got.Status, err)
			}
			time.Sleep(time.Minute)
			if got, err = e.reconcile("move"); err != nil || (got.Status.Reason == "Expired") == done || (got.Status.Phase == "Completed") != done {
				t.Fatalf("done %v: status %+v, error %v", done, got.Status, err)
			}
		})
	}
}

// The webhook must not use the GPUs of a placement that was replaced meanwhile.
func TestReplacedPlacementIsNotOffered(t *testing.T) {
	e := newEvictionEnv(t, movePlacement("move", "move-1", "", "web"))
	if _, err := e.reconcile("move"); err != nil || !e.offered("web") {
		t.Fatalf("offered %v, error %v", e.offered("web"), err)
	}
	pl, _ := e.reconcile("move")
	pl.Generation = 2
	if err := e.client.Update(context.Background(), pl); err != nil {
		t.Fatal(err)
	}
	e.r.ClusterState = &clusterstate.ClusterState{}
	if _, err := e.reconcile("move"); err != nil || e.offered("web") {
		t.Fatalf("offered %v, error %v", e.offered("web"), err)
	}
}

// Nothing else reconciles the placement when the GPU is back.
func TestMissingGPUIsCheckedAgain(t *testing.T) {
	pl := movePlacement("move", "move-1", "", "web")
	pl.Spec.GPUDevices = []string{"gpu-7"}
	e := newEvictionEnv(t, pl)
	result, err := e.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(pl)})
	if got, _ := e.reconcile("move"); err != nil || result.RequeueAfter != time.Minute || got.Status.Phase != "Failed" || e.offered("web") {
		t.Fatalf("result %+v, status %+v, error %v", result, got.Status, err)
	}
}

// A second Pod must not get the placement while the status cannot be written.
func TestFailedWriteKeepsThePlacementUsed(t *testing.T) {
	e := newEvictionEnv(t, movePlacement("move", "move-1", "", "web"))
	if _, err := e.reconcile("move"); err != nil {
		t.Fatal(err)
	}
	if err := e.client.Create(context.Background(), e.use("new", "web")); err != nil {
		t.Fatal(err)
	}
	e.failStatus = "Matched"
	if _, err := e.reconcile("move"); err == nil || e.offered("web") {
		t.Fatalf("offered %v, error %v", e.offered("web"), err)
	}
}

func TestStuckReplacementLosesItsPin(t *testing.T) {
	stuck := func(pod *corev1.Pod) {
		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable}}
	}
	for name, tc := range map[string]struct {
		change func(*corev1.Pod)
		early  bool
		phase  string
		pin    string
	}{
		"stuck":              {change: stuck, phase: "Failed"},
		"not yet":            {change: stuck, early: true, phase: "Matched", pin: "GPU-0,GPU-1"},
		"not looked at":      {change: func(*corev1.Pod) {}, phase: "Matched", pin: "GPU-0,GPU-1"},
		"starting":           {change: func(pod *corev1.Pod) { run(pod).Status = corev1.PodStatus{} }, phase: "Matched", pin: "GPU-0,GPU-1"},
		"running":            {change: func(pod *corev1.Pod) { run(pod) }, phase: "Completed", pin: "GPU-0,GPU-1"},
		"pin of someone":     {change: func(pod *corev1.Pod) { stuck(pod); pod.Annotations[pinKey] = "GPU-7" }, phase: "Failed", pin: "GPU-7"},
		"pin of someone, no": {change: func(pod *corev1.Pod) { stuck(pod); delete(pod.Annotations, pinKey) }, phase: "Failed"},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := newEvictionEnv(t, expiring(""))
				if _, err := e.reconcile("move"); err != nil {
					t.Fatal(err)
				}
				pod := e.use("new", "web")
				pod.Annotations["example.com/gpus"] = "GPU-0,GPU-1"
				tc.change(pod)
				if err := e.client.Create(context.Background(), pod); err != nil {
					t.Fatal(err)
				}
				if !tc.early {
					time.Sleep(time.Minute)
				}
				for range 2 {
					got, err := e.reconcile("move")
					if err != nil || got.Status.Phase != tc.phase || (got.Status.Reason == "Expired") != (tc.phase == "Failed") || got.Status.ConsumedAt == nil {
						t.Fatalf("status %+v, error %v", got.Status, err)
					}
				}
				var got corev1.Pod
				if err := e.client.Get(context.Background(), client.ObjectKeyFromObject(pod), &got); err != nil {
					t.Fatal(err)
				}
				if got.Annotations[pinKey] != tc.pin || got.Annotations[placementAnnotation] == "" || got.Annotations["example.com/gpus"] == "" {
					t.Errorf("annotations %v", got.Annotations)
				}
			})
		})
	}
}

// HAMi can bind the Pod between the read and the patch.
func TestPinStaysOnAPodThatChanged(t *testing.T) {
	ctx := context.Background()
	pod := podWithLabels("new", nil)
	pod.Annotations = map[string]string{placementAnnotation: "GPU-0,k8s-node01", pinKey: "GPU-0"}
	e := newEvictionEnv(t, pod)
	var read, current corev1.Pod
	if err := e.client.Get(ctx, client.ObjectKeyFromObject(pod), &read); err != nil {
		t.Fatal(err)
	}
	bound := read.DeepCopy()
	bound.Spec.NodeName = "k8s-node01"
	if err := e.client.Update(ctx, bound); err != nil {
		t.Fatal(err)
	}
	if err := e.r.unpin(ctx, &read); err == nil {
		t.Error("the patch ignored the change")
	}
	if err := e.client.Get(ctx, client.ObjectKeyFromObject(pod), &current); err != nil || current.Annotations[pinKey] != "GPU-0" {
		t.Errorf("annotations %v, error %v", current.Annotations, err)
	}
}

// The user's own pin comes back when the one from the webhook goes.
func TestUnpinRestoresThePinOfTheUser(t *testing.T) {
	ctx := context.Background()
	for _, own := range []string{"GPU-7", "GPU-0"} {
		pod := podWithLabels("new", nil)
		pod.Annotations = map[string]string{placementAnnotation: "GPU-0,k8s-node01", pinKey: "GPU-0", cache.OriginalPinAnnotation: own}
		e := newEvictionEnv(t, pod)
		for range 2 {
			var got corev1.Pod
			if err := e.client.Get(ctx, client.ObjectKeyFromObject(pod), &got); err != nil {
				t.Fatal(err)
			}
			if err := e.r.unpin(ctx, &got); err != nil {
				t.Fatal(err)
			}
			if err := e.client.Get(ctx, client.ObjectKeyFromObject(pod), &got); err != nil || got.Annotations[pinKey] != own {
				t.Fatalf("annotations %v, error %v, want %s", got.Annotations, err, own)
			}
		}
	}
}
