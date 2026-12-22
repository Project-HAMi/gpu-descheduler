package cache

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	placementv1 "gpu-descheduler/pkg/gpu-descheduler/api/v1"
)

func withTimeout(t *testing.T, name string, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { f(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("%s did not return: deadlock", name)
	}
}

func TestCleanupOfExpiredReqIDsReturns(t *testing.T) {
	consumedReqMu.Lock()
	consumedReqIDs["default/expired-req"] = ConsumedReqInfo{ReqID: "expired-req", PlacementNS: "default", ConsumedAt: time.Now().Add(-2 * ConsumedReqIDTTL)}
	consumedReqMu.Unlock()
	t.Cleanup(func() { UnmarkReqIDConsumed("default", "expired-req") })

	withTimeout(t, "CleanExpiredConsumedReqIDs", func() {
		if n := CleanExpiredConsumedReqIDs(); n != 1 {
			t.Errorf("cleaned %d", n)
		}
	})
	withTimeout(t, "IsReqIDConsumed after cleanup", func() {
		if IsReqIDConsumed("default", "expired-req") {
			t.Error("expired ReqID still present")
		}
	})
}

// Nothing reconciles the placement between the refused Pod and the next one.
func TestAbandonedPlacementIsOfferedAgain(t *testing.T) {
	pl := &placementv1.HamiPodPlacement{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "default"}, Spec: placementv1.HamiPodPlacementSpec{ReqID: "abandoned"}}
	GetGlobalCache().AddOrUpdate(pl)
	t.Cleanup(func() { GetGlobalCache().Clear(); UnmarkReqIDConsumed("default", "abandoned") })
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "default"}}
	for range 2 {
		if !Consume(pl, pod) {
			t.Fatal("not offered")
		}
		if Consume(pl, pod) || len(PlacementsForPod(pod)) != 0 {
			t.Fatal("offered while the Pod may still appear")
		}
		info := consumedReqIDs["default/abandoned"]
		info.ConsumedAt = time.Now().Add(-2 * admissionGrace)
		consumedReqIDs["default/abandoned"] = info
	}
	edited := pl.DeepCopy()
	edited.Generation = 2
	recreated := pl.DeepCopy()
	recreated.UID = "other"
	for _, now := range []*placementv1.HamiPodPlacement{edited, recreated} {
		GetGlobalCache().AddOrUpdate(now)
		if Consume(pl, pod) {
			t.Fatalf("consumed an outdated placement, now %+v", now.ObjectMeta)
		}
	}
	GetGlobalCache().AddOrUpdate(pl)
	MarkReqIDConsumed("abandoned", "default", "p", "default", "pod", "Matched")
	if Consume(pl, pod) || len(PlacementsForPod(pod)) != 0 {
		t.Fatal("offered although its Pod exists")
	}
}
