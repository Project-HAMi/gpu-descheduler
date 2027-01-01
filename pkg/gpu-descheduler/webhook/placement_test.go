package webhook

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"strings"
	"sync"
	"testing"

	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	placementv1 "gpu-descheduler/pkg/gpu-descheduler/api/v1"
	"gpu-descheduler/pkg/gpu-descheduler/cache"
	clusterstate "gpu-descheduler/pkg/gpu-descheduler/cluster_state"
)

func newMutator(nodes ...client.Object) PodMutator {
	if len(nodes) == 0 {
		nodes = []client.Object{&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "k8s-gpu-3080x2"}}}
	}
	return PodMutator{
		Client:  fake.NewClientBuilder().WithObjects(nodes...).Build(),
		Decoder: admission.NewDecoder(scheme.Scheme), ClusterState: clusterstate.NewFakeClusterState(),
	}
}

func offer(t *testing.T, names ...string) {
	for i, name := range names {
		pl := &placementv1.HamiPodPlacement{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: name, UID: types.UID("uid-" + name)}}
		pl.CreationTimestamp.Time = pl.CreationTimestamp.AddDate(0, 0, i)
		pl.Spec = placementv1.HamiPodPlacementSpec{ReqID: "req-" + name, NodeName: "k8s-gpu-3080x2", GPUDevices: []string{"gpu-0"}}
		cache.InitGlobalCache().AddOrUpdate(pl)
		t.Cleanup(func() {
			cache.GetGlobalCache().Delete("default", name)
			cache.UnmarkReqIDConsumed("default", "req-"+name)
		})
	}
}

// admit sends the Pod through the webhook and returns its annotations then,
// nil when the webhook leaves it alone.
func admit(ctx context.Context, t *testing.T, annotations map[string]string, nodes ...client.Object) (map[string]string, admission.Response) {
	raw, err := json.Marshal(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Annotations: annotations}, Spec: corev1.PodSpec{SchedulerName: "hami-scheduler"}})
	if err != nil {
		t.Error(err)
	}
	m := newMutator(nodes...)
	resp := m.Handle(ctx, admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: raw}}})
	if resp.Patch == nil {
		return nil, resp
	}
	var patch []struct {
		Path  string
		Value any
	}
	if err := json.Unmarshal(resp.Patch, &patch); err != nil {
		t.Errorf("patch %s: %v", resp.Patch, err)
	}
	got := maps.Clone(annotations)
	for _, op := range patch {
		if strings.HasPrefix(op.Path, "/metadata/labels") {
			continue
		}
		if value, ok := op.Value.(string); ok {
			got[strings.ReplaceAll(strings.TrimPrefix(op.Path, "/metadata/annotations/"), "~1", "/")] = value
			continue
		}
		got = map[string]string{} // it replaces all annotations
		for key, value := range op.Value.(map[string]any) {
			got[key] = value.(string)
		}
	}
	return got, resp
}

// The API server calls the webhook again when a later webhook changes the Pod.
func TestSecondCallForAPodTakesNoOtherPlacement(t *testing.T) {
	offer(t, "a", "b")
	added, _ := admit(t.Context(), t, nil)
	if added[cache.PlacementRefAnnotation] != "a/uid-a" || added["hami.placement.com/target-node"] != "k8s-gpu-3080x2" ||
		added["hami.placement.com/placement"] != "GPU-7e6e20c7-9ebf-887b-9448-07d4a17068a8,k8s-gpu-3080x2" ||
		added["nvidia.com/use-gpuuuid"] != "GPU-7e6e20c7-9ebf-887b-9448-07d4a17068a8" {
		t.Fatalf("annotations %v", added)
	}
	if again, resp := admit(t.Context(), t, added); again != nil || !resp.Allowed || cache.IsReqIDConsumed("default", "req-b") {
		t.Fatalf("the second call placed the Pod again: %v", again)
	}
	if next, _ := admit(t.Context(), t, nil); next[cache.PlacementRefAnnotation] != "b/uid-b" {
		t.Fatalf("the next Pod got %v", next)
	}
}

// HAMi keeps the reserved GPU for the Pod with this label.
func TestPlacedPodGetsTheUIDOfThePlacementAsLabel(t *testing.T) {
	for labels, want := range map[string]string{
		`{}`:          `{"op":"add","path":"/metadata/labels","value":{"hami.placement.com/placement-uid":"uid-a"}}`,
		`{"app":"x"}`: `{"op":"add","path":"/metadata/labels/hami.placement.com~1placement-uid","value":"uid-a"}`,
	} {
		t.Run(labels, func(t *testing.T) {
			offer(t, "a")
			raw := []byte(`{"apiVersion":"v1","kind":"Pod","metadata":{"namespace":"default","labels":` + labels + `},"spec":{"schedulerName":"hami-scheduler"}}`)
			m := newMutator()
			resp := m.Handle(t.Context(), admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: raw}}})
			if !strings.Contains(string(resp.Patch), want) {
				t.Fatalf("patch %s", resp.Patch)
			}
		})
	}
}

func TestConcurrentPodsGetDifferentPlacements(t *testing.T) {
	names := []string{"a", "b", "c", "d"}
	offer(t, names...)
	var mu sync.Mutex
	var wg sync.WaitGroup
	got := map[string]int{}
	for range 8 {
		wg.Go(func() {
			added, _ := admit(t.Context(), t, nil)
			mu.Lock()
			defer mu.Unlock()
			got[added[cache.PlacementRefAnnotation]]++
		})
	}
	wg.Wait()
	for _, name := range names {
		if got[name+"/uid-"+name] != 1 {
			t.Fatalf("placements used %v", got)
		}
	}
}

func TestRequestThatTimedOutKeepsThePlacement(t *testing.T) {
	offer(t, "a")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, resp := admit(ctx, t, nil); resp.Allowed || cache.IsReqIDConsumed("default", "req-a") {
		t.Fatalf("response %+v", resp)
	}
}

func TestPinOfTheUserIsKept(t *testing.T) {
	const target = "GPU-7e6e20c7-9ebf-887b-9448-07d4a17068a8"
	for _, own := range []map[string]string{{"a": "b"}, {"nvidia.com/use-gpuuuid": "GPU-7"}} {
		offer(t, "a")
		got, _ := admit(t.Context(), t, own)
		pin, kept := got[cache.OriginalPinAnnotation]
		if got["nvidia.com/use-gpuuuid"] != target || pin != own["nvidia.com/use-gpuuuid"] || kept != (own["a"] == "") || got["a"] != own["a"] {
			t.Errorf("%v became %v", own, got)
		}
		cache.UnmarkReqIDConsumed("default", "req-a")
	}
}

// A placement whose GPU is gone must not keep the next one from its Pod.
func TestNextPlacementIsUsed(t *testing.T) {
	offer(t, "a", "b")
	gone, _ := cache.GetGlobalCache().Get("default", "a")
	gone.Spec.GPUDevices = []string{"gpu-7"}
	cache.GetGlobalCache().AddOrUpdate(gone)
	got, resp := admit(t.Context(), t, nil)
	if got[cache.PlacementRefAnnotation] != "b/uid-b" || len(resp.Warnings) != 1 || cache.IsReqIDConsumed("default", "req-a") {
		t.Fatalf("annotations %v, warnings %v", got, resp.Warnings)
	}
}

func TestPodOfAnotherSchedulerIsLeftAlone(t *testing.T) {
	offer(t, "a")
	raw := []byte(`{"apiVersion":"v1","kind":"Pod","metadata":{"namespace":"default"},"spec":{"schedulerName":"other"}}`)
	m := newMutator()
	resp := m.Handle(t.Context(), admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: raw}}})
	if !resp.Allowed || resp.Patch != nil || cache.IsReqIDConsumed("default", "req-a") {
		t.Fatalf("response %+v", resp)
	}
}

// A Pod without a pin could land on any GPU and leave the placement used up.
func TestDeviceThatHAMiCannotPin(t *testing.T) {
	m := newMutator()
	gpu, _ := m.ClusterState.GetDeviceInfoByIndexOnNode("k8s-gpu-3080x2", 0)
	gpu.Type, gpu.DeviceVendor = "GCU", "unknown"
	if _, _, err := m.resolveGPUDeviceUUIDsWithKey(t.Context(), "k8s-gpu-3080x2", []string{"gpu-0"}); err == nil {
		t.Fatal("no error")
	}
}

// The scheduler metrics can still list a node that is gone.
func TestDeletedNodeIsNotUsed(t *testing.T) {
	m := newMutator(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "another-node"}})
	if _, _, err := m.resolveGPUDeviceUUIDsWithKey(t.Context(), "k8s-gpu-3080x2", []string{"gpu-0"}); err == nil || !strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("got %v, want an error that the node does not exist", err)
	}
}

// One annotation carries every UUID, and HAMi reads it per vendor.
func TestDevicesOfTwoVendorsAreNotPinnedTogether(t *testing.T) {
	m := newMutator()
	gpu, _ := m.ClusterState.GetDeviceInfoByIndexOnNode("k8s-gpu-3080x2", 1)
	gpu.Type, gpu.DeviceVendor = "AMD-MI300", "AMD"
	_, _, err := m.resolveGPUDeviceUUIDsWithKey(t.Context(), "k8s-gpu-3080x2", []string{"gpu-0", "gpu-1"})
	if err == nil || !strings.Contains(err.Error(), "gpuDevices[1]") {
		t.Fatalf("got %v, want an error for gpuDevices[1]", err)
	}
	if _, key, err := m.resolveGPUDeviceUUIDsWithKey(t.Context(), "k8s-gpu-3080x2", []string{"gpu-0"}); err != nil || key != "nvidia.com/use-gpuuuid" {
		t.Errorf("got %q, %v for the NVIDIA GPU alone", key, err)
	}
}

// HAMi puts no Pod on such a GPU, so the pin would keep the Pod Pending.
func TestUnhealthyTargetIsNotUsed(t *testing.T) {
	const register = `[{"id":"GPU-7e6e20c7-9ebf-887b-9448-07d4a17068a8","index":0,"type":"NVIDIA","health":%v}]`
	for name, tc := range map[string]struct {
		healthy bool
		cordon  string
		used    bool
	}{
		"healthy": {true, "GPU-other", true}, "unhealthy": {false, "", false},
		"cordoned": {true, "GPU-7e6e20c7-9ebf-887b-9448-07d4a17068a8", false},
	} {
		offer(t, "a")
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "k8s-gpu-3080x2", Annotations: map[string]string{
			"hami.io/node-nvidia-register": fmt.Sprintf(register, tc.healthy), "hami.io/device-cordon": tc.cordon,
		}}}
		got, resp := admit(t.Context(), t, nil, node)
		if (got != nil) != tc.used || !resp.Allowed || cache.IsReqIDConsumed("default", "req-a") != tc.used {
			t.Errorf("%s: annotations %v, warnings %v", name, got, resp.Warnings)
		}
		cache.UnmarkReqIDConsumed("default", "req-a")
	}
}
