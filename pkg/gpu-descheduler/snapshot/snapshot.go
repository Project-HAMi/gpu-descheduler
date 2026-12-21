// Package snapshot builds the scheduler's per-GPU view from the Node and Pod
// annotations HAMi writes.
package snapshot

import (
	"context"
	"fmt"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/device/common"
	"github.com/Project-HAMi/HAMi/pkg/util"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// These live in HAMi's pkg/device/nvidia, which needs cgo for NVML. The
// resource names are HAMi's defaults.
const (
	nvidiaDevice        = "NVIDIA"
	remoteMode          = "remote"
	registerAnnotation  = "hami.io/node-nvidia-register"
	allocatedAnnotation = "hami.io/vgpu-devices-allocated"

	resourceCount         corev1.ResourceName = "nvidia.com/gpu"
	resourceMemory        corev1.ResourceName = "nvidia.com/gpumem"
	resourceMemoryPercent corev1.ResourceName = "nvidia.com/gpumem-percentage"
	resourceCores         corev1.ResourceName = "nvidia.com/gpucores"
)

// GPU is a registered GPU and what HAMi has allocated on it.
type GPU struct {
	device.DeviceInfo
	Cordoned  bool
	UsedSlots int64
	UsedMem   int64 // MiB
	UsedCores int64
}

// AllocatedPod is a Pod that holds GPU shares, also before it is bound and
// while it terminates.
type AllocatedPod struct {
	*corev1.Pod
	Node    string
	Devices device.ContainerDevices // one entry per GPU
}

// PendingPod is a Pod that requests GPUs and has no allocation.
type PendingPod struct {
	*corev1.Pod
	Requests []device.ContainerDeviceRequest // one per container, init containers first
}

// Snapshot is the GPU state of the cluster at one point in time.
type Snapshot struct {
	Nodes     map[string]map[string]*GPU // by node name and GPU UUID
	Allocated []AllocatedPod
	Pending   []PendingPod
}

// Build reads Nodes and Pods from c. With the manager's client they come from
// informers. It assumes HAMi's default resource names, memoryFactor,
// defaultMemory and defaultCores.
func Build(ctx context.Context, c client.Reader) (*Snapshot, error) {
	var nodes corev1.NodeList
	if err := c.List(ctx, &nodes); err != nil {
		return nil, fmt.Errorf("list nodes: %w", err)
	}
	var pods corev1.PodList
	if err := c.List(ctx, &pods); err != nil {
		return nil, fmt.Errorf("list pods: %w", err)
	}

	s := &Snapshot{Nodes: make(map[string]map[string]*GPU)}
	for i := range nodes.Items {
		s.addNode(&nodes.Items[i])
	}
	for i := range pods.Items {
		s.addPod(&pods.Items[i])
	}
	return s, nil
}

func (s *Snapshot) addNode(node *corev1.Node) {
	register, ok := node.Annotations[registerAnnotation]
	// HAMi drops a node whose device plugin is gone, the annotation stays.
	if !ok || node.Status.Allocatable.Name(resourceCount, resource.DecimalSI).IsZero() {
		return
	}
	infos, err := device.UnMarshalNodeDevices(register)
	if err != nil {
		klog.ErrorS(err, "Skipping node with an invalid GPU registration", "node", node.Name)
		return
	}
	cordoned := common.CordonedDevices(node.Annotations)
	gpus := make(map[string]*GPU, len(infos))
	for _, info := range infos {
		if info == nil || info.Mode == remoteMode {
			continue
		}
		_, isCordoned := cordoned[info.ID]
		gpus[info.ID] = &GPU{DeviceInfo: *info, Cordoned: isCordoned}
	}
	s.Nodes[node.Name] = gpus
}

func (s *Snapshot) addPod(pod *corev1.Pod) {
	if util.IsPodInTerminatedState(pod) {
		return
	}
	node, assigned := pod.Annotations[util.AssignedNodeAnnotations]
	if !assigned || refused(pod) {
		if requests := gpuRequests(pod); requests != nil && pod.Spec.NodeName == "" && pod.DeletionTimestamp == nil {
			s.Pending = append(s.Pending, PendingPod{Pod: pod, Requests: requests})
		}
		return
	}
	raw, err := device.DecodePodDevices(map[string]string{nvidiaDevice: allocatedAnnotation}, pod.Annotations)
	if err != nil {
		klog.ErrorS(err, "Skipping Pod with an invalid GPU allocation", "pod", klog.KObj(pod))
		return
	}
	// Until the init containers finish, HAMi counts the peak of both phases.
	// A running scheduler keeps that peak for a Pod that is already terminating,
	// a restarted one does not. The snapshot follows the restarted one.
	effective := device.CollapseInitContainerUsage(pod, raw)
	if util.AllNonSidecarInitContainersSucceeded(pod) {
		effective = device.SteadyStateDeviceUsage(pod, raw)
	}
	var devices device.ContainerDevices
	for _, d := range effective[nvidiaDevice] {
		devices = append(devices, d...)
	}
	if len(devices) == 0 {
		return
	}
	s.Allocated = append(s.Allocated, AllocatedPod{Pod: pod, Node: node, Devices: devices})
	for _, d := range devices {
		if gpu := s.Nodes[node][d.UUID]; gpu != nil {
			gpu.UsedSlots += d.Slots
			gpu.UsedMem += d.Usedmem
			gpu.UsedCores += d.Usedcores
		}
	}
}

// refused reports whether the last scheduling cycle found no node for the Pod.
// An allocation from an earlier cycle whose bind failed then stays in the
// annotations, but HAMi no longer counts it. A retry that passed Filter and is
// not bound yet looks the same.
func refused(pod *corev1.Pod) bool {
	if pod.Spec.NodeName != "" {
		return false
	}
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodScheduled {
			return c.Status == corev1.ConditionFalse && c.Reason == corev1.PodReasonUnschedulable
		}
	}
	return false
}

// gpuRequests returns nil when no container requests a GPU.
func gpuRequests(pod *corev1.Pod) []device.ContainerDeviceRequest {
	var requests []device.ContainerDeviceRequest
	found := false
	for _, containers := range [][]corev1.Container{pod.Spec.InitContainers, pod.Spec.Containers} {
		for i := range containers {
			request := gpuRequest(containers[i].Resources.Limits)
			found = found || request.Nums > 0
			requests = append(requests, request)
		}
	}
	if !found {
		return nil
	}
	return requests
}

// gpuRequest reads limits only: the API server requires them for extended
// resources and keeps requests equal.
func gpuRequest(limits corev1.ResourceList) device.ContainerDeviceRequest {
	value := func(name corev1.ResourceName) int64 {
		return limits.Name(name, resource.DecimalSI).Value()
	}
	if value(resourceCount) == 0 {
		return device.ContainerDeviceRequest{}
	}
	request := device.ContainerDeviceRequest{
		Nums:             value(resourceCount),
		Type:             nvidiaDevice,
		Memreq:           value(resourceMemory),
		MemPercentagereq: value(resourceMemoryPercent),
		Coresreq:         value(resourceCores),
	}
	if request.Memreq == 0 && request.MemPercentagereq == 0 {
		request.MemPercentagereq = 100
	}
	return request
}
