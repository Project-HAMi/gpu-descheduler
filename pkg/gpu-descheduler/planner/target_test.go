package planner

import (
	"errors"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/ptr"
)

func TestCheckTarget(t *testing.T) {
	limits := func(kv ...string) corev1.ResourceRequirements {
		l := corev1.ResourceList{}
		for i := 0; i < len(kv); i += 2 {
			l[corev1.ResourceName("nvidia.com/"+kv[i])] = resource.MustParse(kv[i+1])
		}
		return corev1.ResourceRequirements{Limits: l}
	}
	// GPUs 0 and 1 are on one NUMA node, 2 on another.
	numa := func(bind, policy string) func(cluster, *corev1.Pod) {
		return func(c cluster, p *corev1.Pod) {
			c.Nodes["n"].GPUs["n/gpu-2"].Numa = 1
			p.Annotations[numaAnnotation], p.Annotations["hami.io/gpu-scheduler-policy"] = bind, policy
		}
	}
	for name, tc := range map[string]struct {
		setup   func(c cluster, pod *corev1.Pod)
		limits  corev1.ResourceRequirements
		indexes []uint
		want    string // empty when the Pod fits
	}{
		"fits": {limits: limits("gpu", "1", "gpumem", "14336"), indexes: []uint{1}},
		// The Pod itself holds 10 of 24 GB on GPU 0.
		"its own share is released":  {limits: limits("gpu", "1", "gpumem", "24576"), indexes: []uint{0}},
		"memory":                     {limits: limits("gpu", "1", "gpumem", "14337"), indexes: []uint{1}, want: "no room"},
		"100 cores on a shared GPU":  {limits: limits("gpu", "1", "gpumem", "100", "gpucores", "100"), indexes: []uint{1}, want: "no room"},
		"percentage of a larger GPU": {limits: limits("gpu", "1", "gpumem-percentage", "80"), indexes: []uint{2}, want: "no room"},
		"0 cores on a GPU without cores": {limits: limits("gpu", "1", "gpumem", "100"), indexes: []uint{1}, want: "no room",
			setup: func(c cluster, _ *corev1.Pod) { c.Nodes["n"].GPUs["n/gpu-1"].UsedCores = 100 }},
		"no free slot": {limits: limits("gpu", "1", "gpumem", "100"), indexes: []uint{1}, want: "no room",
			setup: func(c cluster, _ *corev1.Pod) { c.Nodes["n"].GPUs["n/gpu-1"].UsedSlots = 10 }},
		"two GPUs on one target":  {limits: limits("gpu", "2", "gpumem", "100"), indexes: []uint{1}, want: "no room"},
		"two GPUs on two targets": {limits: limits("gpu", "2", "gpumem", "100"), indexes: []uint{1, 2}},
		"a GPU that is not there": {limits: limits("gpu", "1", "gpumem", "100"), indexes: []uint{7}, want: "no room"},
		"a cordoned GPU":          {limits: limits("gpu", "1", "gpumem", "100"), indexes: []uint{1}, want: "cordoned", setup: func(c cluster, _ *corev1.Pod) { c.Nodes["n"].GPUs["n/gpu-1"].Cordoned = true }},
		"an unhealthy GPU":        {limits: limits("gpu", "1", "gpumem", "100"), indexes: []uint{1}, want: "unhealthy", setup: func(c cluster, _ *corev1.Pod) { c.Nodes["n"].GPUs["n/gpu-1"].Health = false }},
		"an excluded GPU":         {limits: limits("gpu", "1", "gpumem", "100"), indexes: []uint{1}, want: "exclude", setup: func(_ cluster, p *corev1.Pod) { p.Annotations[noUseUUIDAnnotation] = "n/gpu-1" }},
		"its own pin is replaced": {limits: limits("gpu", "1", "gpumem", "100"), indexes: []uint{1}, setup: func(_ cluster, p *corev1.Pod) { p.Annotations[useUUIDAnnotation] = "n/gpu-0" }},
		"its own CPU is released": {limits: limits("gpu", "1", "gpumem", "100"), indexes: []uint{1}, setup: func(_ cluster, p *corev1.Pod) {
			p.Spec.Containers[0].Resources.Requests = corev1.ResourceList{"cpu": resource.MustParse("5")}
		}},
		"a cordoned node":            {limits: limits("gpu", "1", "gpumem", "100"), indexes: []uint{1}, want: "does not take", setup: func(c cluster, _ *corev1.Pod) { c.Nodes["n"].Spec.Unschedulable = true }},
		"two GPUs of one NUMA node":  {limits: limits("gpu", "2", "gpumem", "100"), indexes: []uint{0, 1, 2}, setup: numa("true", "")},
		"two GPUs of two NUMA nodes": {limits: limits("gpu", "2", "gpumem", "100"), indexes: []uint{1, 2}, want: "no room", setup: numa("true", "")},
		"without numa-bind":          {limits: limits("gpu", "2", "gpumem", "100"), indexes: []uint{1, 2}, setup: numa("false", "")},
		"numa-bind, topology-aware":  {limits: limits("gpu", "1", "gpumem", "100"), indexes: []uint{2}, want: "can miss the target", setup: numa("true", "topology-aware")},
		"a MIG GPU":                  {limits: limits("gpu", "1", "gpumem", "100"), indexes: []uint{1}, want: ErrNotModelled.Error(), setup: func(c cluster, _ *corev1.Pod) { c.Nodes["n"].GPUs["n/gpu-1"].Mode = "mig" }},
		"a Pod without NVIDIA GPUs":  {indexes: []uint{1}, want: ErrNotModelled.Error()},
		"a node without NVIDIA GPUs": {limits: limits("gpu", "1"), indexes: []uint{1}, want: ErrNotModelled.Error(), setup: func(c cluster, _ *corev1.Pod) { delete(c.Nodes, "n") }},
	} {
		t.Run(name, func(t *testing.T) {
			c := newCluster()
			c.node("n", 24, 24, 48)
			pod := c.run("old", "n/gpu-0", 10, 0, 0).Pod
			c.run("neighbour", "n/gpu-1", 10, 0, 0)
			c.run("large", "n/gpu-2", 15, 0, 0)
			pod.Spec.Containers[0].Resources = tc.limits
			if tc.setup != nil {
				tc.setup(c, pod)
			}
			err := CheckTarget("spread", c.Snapshot, pod, "n", tc.indexes)
			if (tc.want == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), tc.want)) {
				t.Fatalf("error %v, want %q", err, tc.want)
			}
		})
	}
}

// Containers and sidecars share the target GPUs, other init containers give their share back.
func TestCheckTargetCountsEveryContainer(t *testing.T) {
	c := newCluster()
	c.node("n", 24)
	pod := newPod("old", 0)
	part := corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1"), "nvidia.com/gpumem": resource.MustParse("12288")}}
	pod.Spec.InitContainers = []corev1.Container{{Name: "init", Resources: part}}
	pod.Spec.Containers = []corev1.Container{{Name: "a", Resources: part}, {Name: "b", Resources: part}}
	if err := CheckTarget("spread", c.Snapshot, pod, "n", []uint{0}); err != nil {
		t.Fatal(err)
	}
	pod.Spec.InitContainers[0].RestartPolicy = ptr.To(corev1.ContainerRestartPolicyAlways)
	if err := CheckTarget("spread", c.Snapshot, pod, "n", []uint{0}); err == nil || errors.Is(err, ErrNotModelled) {
		t.Fatalf("error %v, want no room", err)
	}
}
