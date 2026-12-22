package planner

import (
	"maps"
	"slices"
	"strings"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/util"
	corev1 "k8s.io/api/core/v1"
	k8sresource "k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/component-helpers/resource"
	corev1helpers "k8s.io/component-helpers/scheduling/corev1"
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"
	"k8s.io/klog/v2"

	"gpu-descheduler/pkg/gpu-descheduler/snapshot"
)

// These mirror HAMi's pkg/device/nvidia.
const (
	hamiCoreMode        = "hami-core"
	nvidiaDevice        = "NVIDIA"
	useUUIDAnnotation   = "nvidia.com/use-gpuuuid"
	noUseUUIDAnnotation = "nvidia.com/nouse-gpuuuid"
	useTypeAnnotation   = "nvidia.com/use-gputype"
	noUseTypeAnnotation = "nvidia.com/nouse-gputype"
	modeAnnotation      = "nvidia.com/vgpu-mode"
	numaAnnotation      = "nvidia.com/numa-bind"
)

// usage is what one Pod takes from a GPU.
type usage struct{ slots, mem, cores int64 }

func charge(gpu *snapshot.GPU, u usage) {
	gpu.UsedSlots += u.slots
	gpu.UsedMem += u.mem
	gpu.UsedCores += u.cores
}

func release(gpu *snapshot.GPU, u usage) {
	charge(gpu, usage{-u.slots, -u.mem, -u.cores})
}

// needs returns what the request takes on this GPU: a percentage depends on
// the GPU's memory.
func needs(request device.ContainerDeviceRequest, gpu *snapshot.GPU) usage {
	mem := request.Memreq
	if mem == 0 {
		mem = gpu.Devmem * request.MemPercentagereq / 100
	}
	return usage{1, mem, request.Coresreq}
}

// usable reports whether HAMi puts new Pods on the GPU and it is modelled here.
func usable(gpu *snapshot.GPU) bool {
	return gpu.Mode == hamiCoreMode && gpu.Health && !gpu.Cordoned
}

// fits mirrors Fit in HAMi's pkg/device/nvidia for a single GPU. MIG and MPS
// are not modelled, and the pins are left to selects.
func fits(policy string, pod *corev1.Pod, request device.ContainerDeviceRequest, gpu *snapshot.GPU) bool {
	need := needs(request, gpu)
	switch {
	case !usable(gpu),
		gpu.UsedSlots >= gpu.Count,
		gpu.Devmem-gpu.UsedMem < need.mem,
		gpu.Devcore-gpu.UsedCores < need.cores,
		// 100 cores ask for the GPU alone, 0 cores need some left.
		gpu.Devcore == 100 && need.cores == 100 && gpu.UsedSlots > 0,
		gpu.Devcore != 0 && gpu.UsedCores == gpu.Devcore && need.cores == 0:
		return false
	}
	if mode, ok := pod.Annotations[modeAnnotation]; ok && !strings.Contains(mode, gpu.Mode) {
		return false
	}
	mutex := util.PolicyContains(util.GetGPUSchedulerPolicyByPod(policy, pod), util.GPUSchedulerPolicyMutex)
	return !mutex || gpu.UsedSlots == 0
}

// selects reports whether the Pod's own pins allow the GPU.
func selects(pod *corev1.Pod, gpu *snapshot.GPU) bool {
	return device.CheckUUID(pod.Annotations, gpu.ID, useUUIDAnnotation, noUseUUIDAnnotation, nvidiaDevice) &&
		device.CheckType(pod.Annotations, gpu.Type, useTypeAnnotation, noUseTypeAnnotation)
}

// admits checks what kube descheduler's NodeFit checks, except for requests.
func admits(node *corev1.Node, pod *corev1.Pod) bool {
	if node.Spec.Unschedulable {
		return false
	}
	if ok, err := nodeaffinity.GetRequiredNodeAffinity(pod).Match(node); err != nil || !ok {
		return false
	}
	_, untolerated := corev1helpers.FindMatchingUntoleratedTaint(klog.Background(), node.Spec.Taints, pod.Spec.Tolerations,
		func(t *corev1.Taint) bool { return t.Effect != corev1.TaintEffectPreferNoSchedule }, false)
	return !untolerated
}

// fitsRequests leaves HAMi's resources to fits, like kube-scheduler does. Moves
// stay on the node, so they do not change the result.
func fitsRequests(c snapshot.Config, node *node, pod *corev1.Pod) bool {
	if int64(len(node.running)) >= node.Status.Allocatable.Pods().Value() {
		return false
	}
	free := node.freeRequests()
	for name, quantity := range requested(c, pod) {
		if left := free[name]; left.Cmp(quantity) < 0 {
			return false
		}
	}
	return true
}

// fitsAgain reports whether kube-scheduler puts a replacement of the running
// Pod on its node, of which free is left. It does not when that is negative.
func fitsAgain(c snapshot.Config, pod *corev1.Pod, free corev1.ResourceList) bool {
	for name := range requested(c, pod) {
		if left := free[name]; left.Sign() < 0 {
			return false
		}
	}
	return true
}

// requested returns what the Pod requests apart from HAMi's resources.
func requested(c snapshot.Config, pod *corev1.Pod) corev1.ResourceList {
	hami := []corev1.ResourceName{c.CountName, c.MemoryName, c.MemoryPercentName, c.CoreName, c.PriorityName}
	requests := resource.PodRequests(pod, resource.PodResourcesOptions{UseStatusResources: true})
	maps.DeleteFunc(requests, func(name corev1.ResourceName, quantity k8sresource.Quantity) bool {
		return quantity.IsZero() || slices.Contains(hami, name)
	})
	return requests
}

// freeRequests returns what the running Pods leave of the node, below zero when
// they request more than the node has.
func (n *node) freeRequests() corev1.ResourceList {
	free := n.Status.Allocatable.DeepCopy()
	for _, p := range n.running {
		for name, quantity := range resource.PodRequests(p, resource.PodResourcesOptions{UseStatusResources: true}) {
			left := free[name]
			left.Sub(quantity)
			free[name] = left
		}
	}
	return free
}

// replaceable reports whether a replacement of a running Pod is bound to nothing
// that may have changed since the Pod was scheduled.
func replaceable(pod *corev1.Pod) bool {
	spec := &pod.Spec
	if spec.Affinity != nil && spec.Affinity.PodAffinity != nil &&
		len(spec.Affinity.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution) > 0 {
		return false
	}
	return len(spec.ResourceClaims) == 0 && spec.SchedulingGroup == nil &&
		!slices.ContainsFunc(spec.TopologySpreadConstraints, func(c corev1.TopologySpreadConstraint) bool {
			return c.WhenUnsatisfiable == corev1.DoNotSchedule
		})
}

// modelled reports whether the planner knows every constraint that can keep the
// Pod from a node.
func modelled(policy string, s *snapshot.Snapshot, pod *corev1.Pod) bool {
	spec := &pod.Spec
	if !replaceable(pod) || spec.HostNetwork {
		return false
	}
	// With both, HAMi forgets a GPU that fits when it looks at another NUMA node.
	if _, ok := pod.Annotations[numaAnnotation]; ok &&
		util.PolicyContains(util.GetGPUSchedulerPolicyByPod(policy, pod), util.GPUSchedulerPolicyTopology) {
		return false
	}
	if spec.Affinity != nil && spec.Affinity.PodAntiAffinity != nil &&
		len(spec.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution) > 0 {
		return false
	}
	for _, v := range spec.Volumes {
		if v.PersistentVolumeClaim != nil || v.Ephemeral != nil {
			return false
		}
	}
	for _, c := range slices.Concat(spec.InitContainers, spec.Containers) {
		if slices.ContainsFunc(c.Ports, func(p corev1.ContainerPort) bool { return p.HostPort != 0 }) {
			return false
		}
	}
	for _, pods := range s.Pods {
		for _, other := range pods {
			if repels(other, pod) {
				return false
			}
		}
	}
	return true
}

// repels reports whether a required anti-affinity of other may select pod. A
// namespace selector counts as a match.
func repels(other, pod *corev1.Pod) bool {
	if other.Spec.Affinity == nil || other.Spec.Affinity.PodAntiAffinity == nil {
		return false
	}
	for _, term := range other.Spec.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution {
		namespaces := term.Namespaces
		if len(namespaces) == 0 {
			namespaces = []string{other.Namespace}
		}
		selector, err := metav1.LabelSelectorAsSelector(term.LabelSelector)
		if err != nil || (term.NamespaceSelector != nil || slices.Contains(namespaces, pod.Namespace)) &&
			selector.Matches(labels.Set(pod.Labels)) {
			return true
		}
	}
	return false
}
