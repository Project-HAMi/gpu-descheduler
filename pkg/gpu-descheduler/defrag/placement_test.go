package defrag

import (
	"context"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"

	"gpu-descheduler/pkg/gpu-descheduler/planner"
	"gpu-descheduler/pkg/gpu-descheduler/snapshot"
)

func TestNewPlacement(t *testing.T) {
	rs := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "web-1", Namespace: "team-b", UID: "owner"},
		Spec: appsv1.ReplicaSetSpec{Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web", "pod-template-hash": "1"}}}}
	objects := []runtime.Object{rs, &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: "db", Namespace: "team-b", UID: "owner"}, Status: appsv1.StatefulSetStatus{UpdateRevision: "db-1"}}}
	for name, change := range map[string]func(*batchv1.Job){
		"train": func(*batchv1.Job) {}, "replaced": func(j *batchv1.Job) { j.UID = "other" },
		"queue":     func(j *batchv1.Job) { j.Spec.Completions = nil },
		"failing":   func(j *batchv1.Job) { j.Status.Failed = 2 },
		"per-index": func(j *batchv1.Job) { j.Spec.BackoffLimitPerIndex = ptr.To[int32](1) },
	} {
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "team-b", UID: "owner"},
			Spec: batchv1.JobSpec{Completions: ptr.To[int32](2), BackoffLimit: ptr.To[int32](2)}, Status: batchv1.JobStatus{Failed: 1}}
		change(job)
		objects = append(objects, job)
	}
	for name, tc := range map[string]struct {
		kind, owner string
		labels      map[string]string
		other       map[string]string // a Pod of another workload, revision or ordinal
		err         string
	}{
		"ReplicaSet":          {"ReplicaSet", "web-1", map[string]string{"app": "web", "pod-template-hash": "1"}, map[string]string{"app": "web", "pod-template-hash": "2"}, ""},
		"StatefulSet":         {"StatefulSet", "db", map[string]string{"controller-revision-hash": "db-1", "statefulset.kubernetes.io/pod-name": "db-0"}, map[string]string{"controller-revision-hash": "db-1", "statefulset.kubernetes.io/pod-name": "db-1"}, ""},
		"other revision":      {"StatefulSet", "db", map[string]string{"controller-revision-hash": "db-0", "statefulset.kubernetes.io/pod-name": "db-0"}, nil, "another revision"},
		"indexed Job":         {"Job", "train", map[string]string{"batch.kubernetes.io/controller-uid": "a", "batch.kubernetes.io/job-completion-index": "0"}, map[string]string{"batch.kubernetes.io/controller-uid": "a", "batch.kubernetes.io/job-completion-index": "1"}, ""},
		"replaced Job":        {"Job", "replaced", nil, nil, "may not replace"},
		"work queue":          {"Job", "queue", nil, nil, "may not replace"},
		"failing Job":         {"Job", "failing", nil, nil, "may not replace"},
		"limit per index":     {"Job", "per-index", nil, nil, "may not replace"},
		"Job":                 {"Job", "train", map[string]string{"app": "train", "batch.kubernetes.io/controller-uid": "a"}, map[string]string{"app": "train", "batch.kubernetes.io/controller-uid": "b"}, ""},
		"no such ReplicaSet":  {"ReplicaSet", "web-2", nil, nil, "not found"},
		"Job without a label": {"Job", "train", nil, nil, "has no label"},
		"DaemonSet":           {"DaemonSet", "agent", nil, nil, "owner is a DaemonSet"},
		"no owner":            {"", "", nil, nil, "no controller"},
	} {
		pod := running("moved", 2, 8)
		pod.Labels, pod.OwnerReferences = tc.labels, nil
		if tc.kind != "" {
			pod.OwnerReferences = []metav1.OwnerReference{{Kind: tc.kind, Name: tc.owner, UID: "owner", Controller: ptr.To(true)}}
		}
		pl, err := NewPlacement(context.Background(), kubefake.NewClientset(objects...), pod, "gpu-node-1-3d43bc01", 1, 10*time.Minute)
		if tc.err != "" {
			if err == nil || !strings.Contains(err.Error(), tc.err) {
				t.Errorf("%s: error %v", name, err)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		selector, err := metav1.LabelSelectorAsSelector(&pl.Spec.PodSelector)
		if err != nil || !selector.Matches(labels.Set(tc.labels)) || selector.Matches(labels.Set(tc.other)) {
			t.Errorf("%s: selector %v, error %v", name, selector, err)
		}
		if pl.Namespace != "team-b" || pl.Spec.EvictPod != "moved" || pl.Spec.NodeName != "gpu-node-1" || pl.Spec.GPUDevices[0] != "gpu-1" ||
			pl.Spec.TTLSeconds != 600 || pl.Labels["app.kubernetes.io/managed-by"] != "gpu-descheduler" || pl.Labels["hami.io/defrag-plan"] != "gpu-node-1-3d43bc01" || pl.Labels[ownerLabel] != "owner" {
			t.Errorf("%s: got %+v", name, pl)
		}
	}
	replaced := running("moved", 2, 8)
	replaced.OwnerReferences[0].Name = "web-1"
	if _, err := NewPlacement(context.Background(), kubefake.NewClientset(rs), replaced, "p", 1, 0); err == nil {
		t.Error("a new ReplicaSet with the old name was accepted")
	}
}

func TestPlanIDIsALabel(t *testing.T) {
	name := strings.Repeat("n", 100)
	s := &snapshot.Snapshot{Nodes: map[string]*snapshot.Node{name: {GPUs: map[string]*snapshot.GPU{"GPU-0": {}}}}}
	plan := newPlan(s, &planner.Plan{Blocked: &corev1.Pod{}, Node: name, Frees: "GPU-0"})
	if errs := validation.IsValidLabelValue(plan.ID); len(errs) > 0 {
		t.Errorf("%s: %v", plan.ID, errs)
	}
}
