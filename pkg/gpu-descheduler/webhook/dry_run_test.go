package webhook

import (
	"bytes"
	"testing"

	admissionv1 "k8s.io/api/admission/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	placementv1 "gpu-descheduler/pkg/gpu-descheduler/api/v1"
	"gpu-descheduler/pkg/gpu-descheduler/cache"
	clusterstate "gpu-descheduler/pkg/gpu-descheduler/cluster_state"
)

func TestDryRunLeavesPlacementForRealCreate(t *testing.T) {
	active := cache.InitGlobalCache()
	pl := &placementv1.HamiPodPlacement{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "dry-run-test"}}
	pl.Spec.ReqID = pl.Name
	pl.Spec.NodeName = "k8s-gpu-3080x2"
	pl.Spec.GPUDevices = []string{"gpu-0"}
	active.AddOrUpdate(pl)
	t.Cleanup(func() {
		active.Delete(pl.Namespace, pl.Name)
		cache.UnmarkReqIDConsumed(pl.Namespace, pl.Spec.ReqID)
	})
	dryRun := true
	req := admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
		UID: "preview", Operation: admissionv1.Create, DryRun: &dryRun,
		Object: runtime.RawExtension{Raw: []byte(`{"apiVersion":"v1","kind":"Pod","metadata":{"name":"worker","namespace":"default"},"spec":{"schedulerName":"hami-scheduler"}}`)},
	}}
	m := PodMutator{Decoder: admission.NewDecoder(scheme.Scheme), ClusterState: clusterstate.NewFakeClusterState()}
	preview := m.Handle(t.Context(), req)
	if !preview.Allowed || !bytes.Contains(preview.Patch, []byte("GPU-7e6e20c7")) {
		t.Fatalf("missing preview GPU patch: %+v", preview)
	}
	if _, ok := active.Get(pl.Namespace, pl.Name); !ok || cache.IsReqIDConsumed(pl.Namespace, pl.Spec.ReqID) {
		t.Fatal("preview consumed placement")
	}

	req.UID = "real"
	req.DryRun = nil
	result := m.Handle(t.Context(), req)
	if !result.Allowed || !bytes.Contains(result.Patch, []byte("GPU-7e6e20c7")) || !cache.IsReqIDConsumed(pl.Namespace, pl.Spec.ReqID) {
		t.Fatalf("real CREATE did not consume and patch placement: %+v", result)
	}
}

// A GPU that is not there must not keep the workload from starting.
func TestUnresolvedPlacementIsNotApplied(t *testing.T) {
	active := cache.InitGlobalCache()
	pl := &placementv1.HamiPodPlacement{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "missing-gpu"}}
	pl.Spec.ReqID = pl.Name
	pl.Spec.NodeName = "k8s-gpu-3080x2"
	pl.Spec.GPUDevices = []string{"gpu-7"}
	active.AddOrUpdate(pl)
	t.Cleanup(func() {
		active.Delete(pl.Namespace, pl.Name)
		cache.UnmarkReqIDConsumed(pl.Namespace, pl.Spec.ReqID)
	})
	req := admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
		UID: "rejected", Operation: admissionv1.Create,
		Object: runtime.RawExtension{Raw: []byte(`{"apiVersion":"v1","kind":"Pod","metadata":{"name":"worker","namespace":"default"},"spec":{"schedulerName":"hami-scheduler"}}`)},
	}}
	m := PodMutator{Decoder: admission.NewDecoder(scheme.Scheme), ClusterState: clusterstate.NewFakeClusterState()}
	if resp := m.Handle(t.Context(), req); !resp.Allowed || resp.Patch != nil || len(resp.Warnings) != 1 {
		t.Fatalf("want the Pod unchanged and a warning: %+v", resp)
	}
	if _, ok := active.Get(pl.Namespace, pl.Name); !ok || cache.IsReqIDConsumed(pl.Namespace, pl.Spec.ReqID) {
		t.Fatal("the placement was consumed")
	}
}
