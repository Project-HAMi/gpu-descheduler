package planner

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"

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
	// HAMi takes all GPUs of a container from one NUMA node when the Pod asks for it.
	groups := [][]*snapshot.GPU{gpus}
	if bind, _ := strconv.ParseBool(pod.Annotations[numaAnnotation]); bind {
		byNode := map[int][]*snapshot.GPU{}
		for _, gpu := range gpus {
			byNode[gpu.Numa] = append(byNode[gpu.Numa], gpu)
		}
		groups = nil
		for _, numa := range slices.Sorted(maps.Keys(byNode)) {
			groups = append(groups, byNode[numa])
		}
		if util.PolicyContains(util.GetGPUSchedulerPolicyByPod(policy, pod), util.GPUSchedulerPolicyTopology) && numaNodes(target) > 1 {
			return errors.New("HAMi can miss the target of a Pod with numa-bind and the topology-aware policy")
		}
	}
	for i, request := range requests {
		if request.Nums == 0 {
			continue
		}
		var taken []*snapshot.GPU
		for _, group := range groups {
			taken = nil
			for _, gpu := range group {
				if len(taken) < int(request.Nums) && fits(policy, replacement, request, gpu) {
					taken = append(taken, gpu)
				}
			}
			if len(taken) == int(request.Nums) {
				break
			}
		}
		if len(taken) < int(request.Nums) {
			return fmt.Errorf("the target GPUs on node %s have no room for the Pod", nodeName)
		}
		// Init containers that end give their share back, sidecars keep it.
		if init := pod.Spec.InitContainers; i >= len(init) || util.IsSidecarContainer(&init[i]) {
			for _, gpu := range taken {
				charge(gpu, needs(request, gpu))
			}
		}
	}
	return nil
}

func numaNodes(n *snapshot.Node) int {
	nodes := map[int]bool{}
	for _, gpu := range n.GPUs {
		nodes[gpu.Numa] = true
	}
	return len(nodes)
}
