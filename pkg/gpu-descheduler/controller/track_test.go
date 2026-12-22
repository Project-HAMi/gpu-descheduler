package controller

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"

	"gpu-descheduler/pkg/gpu-descheduler/cache"
)

// use admits a Pod to the placement of the app. It returns the Pod, which the
// API server has not stored yet.
func (e *evictionEnv) use(name, app string) *corev1.Pod {
	e.t.Helper()
	pod := podWithLabels(name, map[string]string{"app": app})
	offered := cache.PlacementsForPod(pod)
	if len(offered) == 0 || !cache.Consume(offered[0], pod) {
		e.t.Fatalf("no placement offered to %s", name)
	}
	pl := offered[0]
	pod.Annotations = map[string]string{
		cache.PlacementRefAnnotation: cache.PlacementRef(pl),
		placementAnnotation:          "GPU-0,GPU-1,k8s-node01", "nvidia.com/use-gpuuuid": "GPU-0,GPU-1",
	}
	return pod
}

// run lets HAMi give the Pod GPU-0.
func run(pod *corev1.Pod) *corev1.Pod {
	if pod.Annotations == nil {
		pod.Annotations = map[string]string{}
	}
	pod.Annotations["hami.io/vgpu-devices-allocated"] = "GPU-0,NVIDIA,1000,0:;"
	pod.Spec.NodeName = "k8s-node01"
	pod.Status = corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}
	return pod
}

func restart() {
	cache.GetGlobalCache().Clear()
	for _, info := range cache.ListAllConsumedReqIDs() {
		cache.UnmarkReqIDConsumed(info.PlacementNS, info.ReqID)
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

func TestCompletedOnlyOnTheTargetGPU(t *testing.T) {
	allocated := func(value string) func(*corev1.Pod) {
		return func(pod *corev1.Pod) { run(pod).Annotations["hami.io/vgpu-devices-allocated"] = value }
	}
	for name, tc := range map[string]struct {
		change  func(*corev1.Pod)
		phase   string
		message string
	}{
		"target":       {func(pod *corev1.Pod) { run(pod) }, "Completed", "is running"},
		"done":         {func(pod *corev1.Pod) { run(pod).Status = corev1.PodStatus{Phase: corev1.PodSucceeded} }, "Completed", "is running"},
		"both targets": {allocated("GPU-0,NVIDIA,1000,0:;GPU-1,NVIDIA,1000,0:;"), "Completed", "is running"},
		"MIG instance": {allocated("GPU-1[1-0],NVIDIA,1000,0:;"), "Completed", "is running"},
		"unscheduled":  {func(*corev1.Pod) {}, "Matched", "was created"},
		"not ready":    {func(pod *corev1.Pod) { run(pod).Status.Conditions = nil }, "Matched", "was created"},
		"failed bind": {func(pod *corev1.Pod) {
			allocated("GPU-2,NVIDIA,1000,0:;")(pod)
			pod.Spec.NodeName, pod.Status = "", corev1.PodStatus{}
		}, "Matched", "was created"},
		"other GPU":        {allocated("GPU-2,NVIDIA,1000,0:;"), "Failed", "got GPU-2"},
		"one other GPU":    {allocated("GPU-0,NVIDIA,1000,0:;GPU-2,NVIDIA,1000,0:;"), "Failed", "got GPU-2"},
		"other GPU, start": {func(pod *corev1.Pod) { allocated("GPU-2,NVIDIA,1000,0:;")(pod); pod.Status = corev1.PodStatus{} }, "Failed", "got GPU-2"},
		"pin removed": {func(pod *corev1.Pod) {
			allocated("GPU-2,NVIDIA,1000,0:;")(pod)
			delete(pod.Annotations, "nvidia.com/use-gpuuuid")
		}, "Failed", "got GPU-2"},
		"invalid": {allocated("GPU-0"), "Failed", "invalid GPU allocation"},
		"no GPU":  {func(pod *corev1.Pod) { delete(run(pod).Annotations, "hami.io/vgpu-devices-allocated") }, "Failed", "no GPU from HAMi"},
		"other vendor": {func(pod *corev1.Pod) {
			delete(run(pod).Annotations, "hami.io/vgpu-devices-allocated")
			delete(pod.Annotations, "nvidia.com/use-gpuuuid")
		}, "Completed", "is running"},
		"other node": {func(pod *corev1.Pod) { run(pod).Spec.NodeName = "k8s-node02" }, "Failed", "on node k8s-node02"},
		"failed":     {func(pod *corev1.Pod) { run(pod).Status = corev1.PodStatus{Phase: corev1.PodFailed} }, "Failed", "failed before"},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEvictionEnv(t, movePlacement("move", "move-1", "", "web"))
			if _, err := e.reconcile("move"); err != nil {
				t.Fatal(err)
			}
			pod := e.use("new", "web")
			tc.change(pod)
			if err := e.client.Create(context.Background(), pod); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				pl, err := e.reconcile("move")
				if err != nil || pl.Status.Phase != tc.phase || !strings.Contains(pl.Status.Message, tc.message) || pl.Status.ConsumedAt == nil {
					t.Fatalf("status %+v, error %v", pl.Status, err)
				}
			}
			if e.offered("web") {
				t.Error("offered again")
			}
		})
	}
}

// Otherwise the workload would count as in a move forever.
func TestPodGoneBeforeItRan(t *testing.T) {
	ctx := context.Background()
	e := newEvictionEnv(t, movePlacement("move", "move-1", "", "web"))
	if _, err := e.reconcile("move"); err != nil {
		t.Fatal(err)
	}
	pod := e.use("new", "web")
	if err := e.client.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	if pl, err := e.reconcile("move"); err != nil || pl.Status.Phase != "Matched" {
		t.Fatalf("status %+v, error %v", pl.Status, err)
	}
	if err := e.client.Delete(ctx, pod); err != nil {
		t.Fatal(err)
	}
	restart()
	for range 2 {
		if pl, err := e.reconcile("move"); err != nil || pl.Status.Phase != "Failed" || pl.Status.ConsumedAt == nil || e.offered("web") {
			t.Fatalf("status %+v, offered %v, error %v", pl.Status, e.offered("web"), err)
		}
	}
}

// 0.0.3 stopped at Matched and wrote no reference on the Pod.
func TestPlacementOfAnOlderVersionIsFinished(t *testing.T) {
	pl := movePlacement("move", "move-1", "", "web")
	pl.Status.Phase, pl.Status.MatchedPodName = "Matched", "new"
	pod := run(podWithLabels("new", map[string]string{"app": "web"}))
	pod.Annotations[placementAnnotation] = "GPU-0,k8s-node01"
	e := newEvictionEnv(t, pl, pod)
	if pl, err := e.reconcile("move"); err != nil || pl.Status.Phase != "Completed" {
		t.Fatalf("status %+v, error %v", pl.Status, err)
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
		if len(cache.PlacementsForPod(podWithLabels("retry", map[string]string{"app": "web"}))) != 0 {
			t.Fatal("offered while the first Pod may still appear")
		}
		time.Sleep(61 * time.Second) // the watch can lag behind the API server
		if len(cache.PlacementsForPod(podWithLabels("retry", map[string]string{"app": "web"}))) != 0 {
			t.Fatal("offered right after the request timeout")
		}
		time.Sleep(30 * time.Second)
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
		if len(cache.PlacementsForPod(podWithLabels("third", map[string]string{"app": "web"}))) != 0 {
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
		check := e.r.ReadyCheck(elected, healthz.Ping)
		close(elected)
		stuck := (&PlacementReconciler{Client: e.client, Cache: cache.NewPlacementCache()}).ReadyCheck(elected, healthz.Ping)
		if check(req) == nil || stuck(req) == nil {
			t.Fatal("ready before the placement is offered")
		}
		if _, err := e.reconcile("move"); err != nil {
			t.Fatal(err)
		}
		if err := check(req); err != nil {
			t.Fatal(err)
		}
		if (&PlacementReconciler{Client: e.client, Cache: e.r.Cache}).ReadyCheck(make(chan struct{}), healthz.Ping)(req) == nil {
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

// A copy made with kubectl carries the reference of the Pod the placement was for.
func TestCopyOfThePodIsNotTracked(t *testing.T) {
	ctx := context.Background()
	e := newEvictionEnv(t, movePlacement("move", "move-1", "", "web"))
	if _, err := e.reconcile("move"); err != nil {
		t.Fatal(err)
	}
	pod := e.use("new", "web")
	duplicate := run(pod.DeepCopy())
	duplicate.Name = "a-copy"
	if err := e.client.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	if _, err := e.reconcile("move"); err != nil {
		t.Fatal(err)
	}
	if err := e.client.Create(ctx, duplicate); err != nil {
		t.Fatal(err)
	}
	if pl, err := e.reconcile("move"); err != nil || pl.Status.Phase != "Matched" || pl.Status.MatchedPodName != "new" {
		t.Fatalf("status %+v, error %v", pl.Status, err)
	}
	if err := e.client.Delete(ctx, pod); err != nil {
		t.Fatal(err)
	}
	if pl, err := e.reconcile("move"); err != nil || pl.Status.Phase != "Failed" || pl.Status.MatchedPodName != "new" {
		t.Fatalf("status %+v, error %v", pl.Status, err)
	}
}

func TestPodWakesItsPlacement(t *testing.T) {
	pod := podWithLabels("new", nil)
	if got := (&PlacementReconciler{}).findPlacementsForPod(t.Context(), pod); len(got) != 0 {
		t.Fatalf("a Pod without a placement wakes %v", got)
	}
	pod.Annotations = map[string]string{cache.PlacementRefAnnotation: "move/uid"}
	if got := (&PlacementReconciler{}).findPlacementsForPod(t.Context(), pod); len(got) != 1 || got[0].String() != "default/move" {
		t.Fatalf("got %v", got)
	}
}

func TestDeletedPlacementIsNotOffered(t *testing.T) {
	pl := movePlacement("move", "move-1", "", "web")
	e := newEvictionEnv(t, pl)
	if _, err := e.reconcile("move"); err != nil || !e.offered("web") {
		t.Fatalf("offered %v, error %v", e.offered("web"), err)
	}
	if err := e.client.Delete(context.Background(), pl); err != nil {
		t.Fatal(err)
	}
	if _, err := e.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(pl)}); err != nil || e.offered("web") {
		t.Fatalf("offered %v, error %v", e.offered("web"), err)
	}
}

// A Deployment replaces the Pod while it still terminates. The time to schedule
// starts when it is gone.
func TestReplacementBeforeTheOldPodIsGone(t *testing.T) {
	ctx := context.Background()
	old := oldPod("old", "web", time.Hour)
	old.Finalizers = []string{"example.com/slow"}
	pl := movePlacement("move", "move-1", "old", "web")
	pl.Spec.TTLSeconds = 60
	pl.CreationTimestamp = metav1.NewTime(time.Now().Add(-30 * time.Second))
	e := newEvictionEnv(t, pl, old)
	if _, err := e.reconcile("move"); err != nil || len(e.evicted) != 1 {
		t.Fatalf("%d evictions, error %v", len(e.evicted), err)
	}
	if err := e.client.Create(ctx, e.use("new", "web")); err != nil {
		t.Fatal(err)
	}
	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(pl)}
	if result, err := e.r.Reconcile(ctx, request); err != nil || result.RequeueAfter != 5*time.Second {
		t.Fatalf("result %+v, error %v, want a look at the old Pod in 5s", result, err)
	}
	if got, err := e.reconcile("move"); err != nil || got.Status.Phase != "Matched" || got.Status.EvictedAt != nil {
		t.Fatalf("status %+v, error %v", got.Status, err)
	}
	if err := e.client.Get(ctx, client.ObjectKeyFromObject(old), old); err != nil {
		t.Fatal(err)
	}
	old.Finalizers = nil
	if err := e.client.Update(ctx, old); err != nil {
		t.Fatal(err)
	}
	if got, err := e.reconcile("move"); err != nil || got.Status.Phase != "Matched" || got.Status.EvictedAt == nil {
		t.Fatalf("status %+v, error %v", got.Status, err)
	}
}
