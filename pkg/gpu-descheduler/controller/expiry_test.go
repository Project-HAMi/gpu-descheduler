package controller

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	placementv1 "gpu-descheduler/pkg/gpu-descheduler/api/v1"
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

// The time of the eviction starts the cooldown of a workload whose move failed.
func TestEvictionIsRecorded(t *testing.T) {
	for name, wait := range map[string]time.Duration{"in time": time.Second, "expired": time.Minute} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := newEvictionEnv(t, expiring("old"), movedPod())
				if got, err := e.reconcile("move"); err != nil || len(e.evicted) != 1 || got.Status.EvictedAt != nil {
					t.Fatalf("status %+v, %d evictions, error %v", got.Status, len(e.evicted), err)
				}
				time.Sleep(wait)
				if got, err := e.reconcile("move"); err != nil || got.Status.EvictedAt == nil || (got.Status.Reason == "Expired") != (name == "expired") {
					t.Fatalf("status %+v, error %v", got.Status, err)
				}
			})
		})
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
