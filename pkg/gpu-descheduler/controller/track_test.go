package controller

import (
	"context"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"gpu-descheduler/pkg/gpu-descheduler/cache"
)

// use admits a Pod to the placement of the app. It returns the Pod, which the
// API server has not stored yet.
func (e *evictionEnv) use(name, app string) *corev1.Pod {
	e.t.Helper()
	pod := podWithLabels(name, map[string]string{"app": app})
	pl, ok := cache.FindPlacementForPod(pod)
	if !ok {
		e.t.Fatalf("no placement offered to %s", name)
	}
	pod.Annotations = map[string]string{cache.PlacementRefAnnotation: cache.PlacementRef(pl)}
	return pod
}

func run(pod *corev1.Pod) *corev1.Pod {
	pod.Spec.NodeName = "k8s-node01"
	pod.Status = corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}
	return pod
}

func restart() {
	cache.GetGlobalCache().Clear()
	for _, info := range cache.ListAllConsumedReqIDs() {
		cache.UnmarkReqIDConsumed(info.ReqID)
	}
}

func TestPlacementFollowsItsOwnPod(t *testing.T) {
	ctx := context.Background()
	// Other Pods with the same labels run already. One used a deleted placement of the same name.
	other, older := podWithLabels("a-replica", map[string]string{"app": "web"}), podWithLabels("a-older", map[string]string{"app": "web"})
	older.Annotations = map[string]string{cache.PlacementRefAnnotation: "move/other-uid"}
	e := newEvictionEnv(t, movePlacement("move", "move-1", "", "web"), run(other), run(older))
	if _, err := e.reconcile("move"); err != nil {
		t.Fatal(err)
	}
	pod := e.use("new", "web")
	if pl, err := e.reconcile("move"); err != nil || pl.Status.Phase != "Pending" || pl.Status.ConsumedAt != nil {
		t.Fatalf("before the Pod appears: %+v, error %v", pl.Status, err)
	}

	if err := e.client.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	if requests := e.r.findPlacementsForPod(ctx, pod); len(requests) != 1 || requests[0].Name != "move" {
		t.Fatalf("requests %v", requests)
	}
	pl, err := e.reconcile("move")
	if err != nil || pl.Status.Phase != "Matched" || pl.Status.MatchedPodName != "new" || pl.Status.ConsumedAt == nil || e.offered("web") {
		t.Fatalf("status %+v, offered %v, error %v", pl.Status, e.offered("web"), err)
	}

	if err := e.client.Status().Update(ctx, run(pod)); err != nil {
		t.Fatal(err)
	}
	e.failStatus = "Completed"
	if _, err := e.reconcile("move"); err == nil {
		t.Fatal("the failed status write was not returned")
	}
	if pl, err = e.reconcile("move"); err != nil || pl.Status.Phase != "Completed" {
		t.Fatalf("status %+v, error %v", pl.Status, err)
	}
	pod.Status = corev1.PodStatus{Phase: corev1.PodFailed}
	if err := e.client.Status().Update(ctx, pod); err != nil {
		t.Fatal(err)
	}
	if pl, err = e.reconcile("move"); err != nil || pl.Status.Phase != "Completed" {
		t.Fatalf("after the Pod failed: %+v, error %v", pl.Status, err)
	}
	if err := e.client.Delete(ctx, pod); err != nil {
		t.Fatal(err)
	}
	restart()
	if pl, err = e.reconcile("move"); err != nil || pl.Status.Phase != "Completed" || e.offered("web") {
		t.Fatalf("after the Pod is gone: %+v, error %v", pl.Status, err)
	}
}

// The process can end before the status shows the Pod.
func TestRestartFindsThePodOfAPlacement(t *testing.T) {
	e := newEvictionEnv(t, movePlacement("move", "move-1", "", "web"))
	if _, err := e.reconcile("move"); err != nil {
		t.Fatal(err)
	}
	if err := e.client.Create(context.Background(), e.use("new", "web")); err != nil {
		t.Fatal(err)
	}
	restart()
	if pl, err := e.reconcile("move"); err != nil || pl.Status.Phase != "Matched" || e.offered("web") {
		t.Fatalf("status %+v, offered %v, error %v", pl.Status, e.offered("web"), err)
	}
}

// A quota or another webhook can refuse the Pod after this webhook placed it.
func TestPlacementOfARefusedPodIsOfferedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEvictionEnv(t, movePlacement("move", "move-1", "", "web"))
		if _, err := e.reconcile("move"); err != nil {
			t.Fatal(err)
		}
		e.use("refused", "web")
		if _, ok := cache.PeekPlacementForPod(podWithLabels("retry", map[string]string{"app": "web"})); ok {
			t.Fatal("offered while the first Pod may still appear")
		}
		time.Sleep(61 * time.Second)
		pl, err := e.reconcile("move")
		if err != nil {
			t.Fatal(err)
		}
		pl.Generation = 2 // nobody used it, so it may change
		if err := e.client.Update(context.Background(), pl); err != nil {
			t.Fatal(err)
		}
		if pl, err := e.reconcile("move"); err != nil || pl.Status.Phase != "Pending" {
			t.Fatalf("status %+v, error %v", pl.Status, err)
		}
		pod := e.use("retry", "web")
		if _, ok := cache.PeekPlacementForPod(podWithLabels("third", map[string]string{"app": "web"})); ok {
			t.Fatal("offered while the second Pod may still appear")
		}
		if err := e.client.Create(context.Background(), pod); err != nil {
			t.Fatal(err)
		}
		if pl, err := e.reconcile("move"); err != nil || pl.Status.MatchedPodName != "retry" {
			t.Fatalf("status %+v, error %v", pl.Status, err)
		}
	})
}

func TestReadyOnlyWhenPlacementsAreOffered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		waiting, done := movePlacement("move", "move-1", "", "web"), movePlacement("done", "done-1", "", "web")
		waiting.Status.Phase, done.Status.Phase = "Pending", "Completed"
		done.CreationTimestamp = metav1.NewTime(placed.Add(time.Second))
		e := newEvictionEnv(t, waiting, done)
		req := httptest.NewRequest("GET", "/readyz", nil)
		elected := make(chan struct{})
		e.r.readyAt.Store(0)
		check := e.r.ReadyCheck(elected)
		close(elected)
		stuck := (&PlacementReconciler{Client: e.client, Cache: cache.NewPlacementCache()}).ReadyCheck(elected)
		if check(req) == nil || stuck(req) == nil {
			t.Fatal("ready before the placement is offered")
		}
		if _, err := e.reconcile("move"); err != nil {
			t.Fatal(err)
		}
		if err := check(req); err != nil {
			t.Fatal(err)
		}
		if (&PlacementReconciler{Client: e.client, Cache: e.r.Cache}).ReadyCheck(make(chan struct{}))(req) == nil {
			t.Fatal("ready without being the leader")
		}
		restart()
		if err := check(req); err != nil {
			t.Fatalf("became unready again: %v", err)
		}
		if stuck(req) == nil {
			t.Fatal("ready before the placement is offered")
		}
		time.Sleep(time.Minute)
		if err := stuck(req); err != nil {
			t.Fatalf("not ready although the placement cannot be offered: %v", err)
		}
	})
}
