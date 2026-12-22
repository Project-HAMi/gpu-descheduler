package planner

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/Project-HAMi/HAMi/pkg/util"
	corev1 "k8s.io/api/core/v1"

	"gpu-descheduler/pkg/gpu-descheduler/snapshot"
)

// ErrNotModelled is returned for GPUs whose rules are not mirrored here.
var ErrNotModelled = errors.New("only NVIDIA GPUs in hami-core mode are modelled")

// CheckTarget reports why HAMi would refuse to run a replacement of the Pod on
// the GPUs with these indexes, once the Pod is gone.
func CheckTarget(policy string, s *snapshot.Snapshot, pod *corev1.Pod, nodeName string, indexes []uint) error {
	target, requests := s.Nodes[nodeName], s.GPURequests(pod)
	if target == nil || requests == nil {
		return ErrNotModelled
	}
	own := map[string]usage{}
	for _, p := range s.Allocated {
		if p.UID == pod.UID && p.Node == nodeName {
			for _, d := range p.Devices {
				u := own[d.UUID]
				own[d.UUID] = usage{u.slots + d.Slots, u.mem + d.Usedmem, u.cores + d.Usedcores}
			}
		}
	}
	replacement := pod.DeepCopy()
	// The webhook pins the replacement to the target.
	delete(replacement.Annotations, useUUIDAnnotation)

	var gpus []*snapshot.GPU
	for _, g := range slices.SortedFunc(maps.Values(target.GPUs), func(a, b *snapshot.GPU) int { return cmp.Compare(a.Index, b.Index) }) {
		if !slices.Contains(indexes, g.Index) {
			continue
		}
		gpu := *g
		switch {
		case !gpu.Health || gpu.Cordoned:
			return fmt.Errorf("gpu-%d on node %s is unhealthy or cordoned", gpu.Index, nodeName)
		case gpu.Mode != hamiCoreMode:
			return ErrNotModelled
		case !selects(replacement, &gpu):
			return fmt.Errorf("the annotations of the Pod exclude gpu-%d on node %s", gpu.Index, nodeName)
		}
		release(&gpu, own[gpu.ID])
		gpus = append(gpus, &gpu)
	}

	n := &node{Node: target.Node, running: slices.DeleteFunc(slices.Clone(s.Pods[nodeName]), func(p *corev1.Pod) bool { return p.UID == pod.UID })}
	if !admits(n.Node, replacement) || !fitsRequests(s.Config, n, replacement) {
		return fmt.Errorf("node %s does not take the Pod: check its taints, node affinity, and free CPU and memory", nodeName)
	}
	for i, request := range requests {
		left := request.Nums
		for _, gpu := range gpus {
			if left > 0 && fits(policy, replacement, request, gpu) {
				left--
				// Init containers that end give their share back, sidecars keep it.
				if init := pod.Spec.InitContainers; i >= len(init) || util.IsSidecarContainer(&init[i]) {
					charge(gpu, needs(request, gpu))
				}
			}
		}
		if left > 0 {
			return fmt.Errorf("the target GPUs on node %s have no room for the Pod", nodeName)
		}
	}
	return nil
}
