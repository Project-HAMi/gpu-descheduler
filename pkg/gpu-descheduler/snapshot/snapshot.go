// Package snapshot builds the scheduler's per-GPU view from the Node and Pod
// annotations HAMi writes.
package snapshot

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/device/common"
	"github.com/Project-HAMi/HAMi/pkg/util"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// These live in HAMi's pkg/device/nvidia, which needs cgo for NVML.
const (
	nvidiaDevice        = "NVIDIA"
	remoteMode          = "remote"
	migMode             = "mig"
	registerAnnotation  = "hami.io/node-nvidia-register"
	allocatedAnnotation = "hami.io/vgpu-devices-allocated"
	migAnnotation       = "hami.io/vgpu-mig-allocations"
)

// GPU is a registered GPU and what HAMi has allocated on it.
type GPU struct {
	device.DeviceInfo
	Cordoned  bool
	UsedSlots int64
	UsedMem   int64 // MiB
	UsedCores int64
}

// AllocatedPod is a Pod that holds GPU shares, also before it is bound, while it
// terminates and after its bind failed.
type AllocatedPod struct {
	*corev1.Pod
	Node     string
	Devices  device.ContainerDevices         // one per GPU
	Requests []device.ContainerDeviceRequest // one per container, init containers first
}

// PendingPod is a Pod that requests GPUs and has no node. It is in Allocated too
// if it still holds the allocation of a failed bind.
type PendingPod struct {
	*corev1.Pod
	Requests []device.ContainerDeviceRequest // one per container, init containers first
}

// Node is a node with GPUs that HAMi schedules on.
type Node struct {
	*corev1.Node
	GPUs map[string]*GPU // by UUID
}

// Snapshot is the GPU state of the cluster at one point in time.
type Snapshot struct {
	Config    Config
	Nodes     map[string]*Node // by name
	Allocated []AllocatedPod
	Pending   []PendingPod
	// Pods are the unfinished Pods of every node, also those without a GPU.
	Pods map[string][]*corev1.Pod
	// Nominated are the nodes preemption is freeing room on.
	Nominated map[string]bool
	// Quotas are the namespaces with a GPU quota that HAMi enforces, or with a
	// quota that is exceeded and so refuses a replacement.
	Quotas map[string]bool
}

// Build reads Nodes, Pods and ResourceQuotas from c. With the manager's client
// they come from informers.
func Build(ctx context.Context, c client.Reader, cfg Config) (*Snapshot, error) {
	var nodes corev1.NodeList
	if err := c.List(ctx, &nodes); err != nil {
		return nil, fmt.Errorf("list nodes: %w", err)
	}
	var pods corev1.PodList
	if err := c.List(ctx, &pods); err != nil {
		return nil, fmt.Errorf("list pods: %w", err)
	}
	var quotas corev1.ResourceQuotaList
	if err := c.List(ctx, &quotas); err != nil {
		return nil, fmt.Errorf("list resource quotas: %w", err)
	}

	s := &Snapshot{
		Config:    cfg,
		Nodes:     make(map[string]*Node),
		Pods:      make(map[string][]*corev1.Pod),
		Nominated: make(map[string]bool),
		Quotas:    make(map[string]bool),
	}
	for i := range quotas.Items {
		s.addQuota(&quotas.Items[i])
	}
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
	if !ok || node.Status.Allocatable.Name(s.Config.CountName, resource.DecimalSI).IsZero() {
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
	s.Nodes[node.Name] = &Node{Node: node, GPUs: gpus}
}

// CheckHealth returns an error when HAMi puts no Pod on the device because it is
// cordoned or, for an NVIDIA GPU, unhealthy. HAMi's metrics do not tell.
func CheckHealth(node *corev1.Node, uuid string) error {
	_, refused := common.CordonedDevices(node.Annotations)[uuid]
	if register, ok := node.Annotations[registerAnnotation]; ok {
		gpus, err := device.UnMarshalNodeDevices(register)
		if err != nil {
			return fmt.Errorf("read the GPUs of node %s: %w", node.Name, err)
		}
		refused = refused || slices.ContainsFunc(gpus, func(gpu *device.DeviceInfo) bool {
			return gpu != nil && gpu.ID == uuid && !gpu.Health
		})
	}
	if refused {
		return fmt.Errorf("%s on node %s is unhealthy or cordoned", uuid, node.Name)
	}
	return nil
}

// addQuota mirrors HAMi, which ignores scoped quotas and counts memory and
// cores only.
func (s *Snapshot) addQuota(quota *corev1.ResourceQuota) {
	for name, hard := range quota.Status.Hard {
		if used := quota.Status.Used[name]; used.Cmp(hard) > 0 {
			s.Quotas[quota.Namespace] = true
		}
	}
	if len(quota.Spec.Scopes) > 0 || (quota.Spec.ScopeSelector != nil && len(quota.Spec.ScopeSelector.MatchExpressions) > 0) {
		return
	}
	for _, name := range []corev1.ResourceName{s.Config.MemoryName, s.Config.CoreName} {
		if _, ok := quota.Spec.Hard["limits."+name]; ok {
			s.Quotas[quota.Namespace] = true
		}
	}
}

func (s *Snapshot) addPod(pod *corev1.Pod) {
	if util.IsPodInTerminatedState(pod) {
		return
	}
	if pod.Spec.NodeName == "" && pod.Status.NominatedNodeName != "" {
		s.Nominated[pod.Status.NominatedNodeName] = true
	}
	node, assigned := pod.Annotations[util.AssignedNodeAnnotations]
	pending := pod.Spec.NodeName == "" && (!assigned || refused(pod))
	if pod.Spec.NodeName != "" {
		s.Pods[pod.Spec.NodeName] = append(s.Pods[pod.Spec.NodeName], pod)
	} else if !pending {
		s.Pods[node] = append(s.Pods[node], pod)
	}
	requests := s.GPURequests(pod)
	if pending && requests != nil && pod.DeletionTimestamp == nil {
		s.Pending = append(s.Pending, PendingPod{Pod: pod, Requests: requests})
	}
	if !assigned {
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
	s.Allocated = append(s.Allocated, AllocatedPod{Pod: pod, Node: node, Devices: devices, Requests: requests})
	if s.Nodes[node] == nil {
		return
	}
	_, isMig := pod.Annotations[migAnnotation]
	for _, d := range devices {
		if gpu := s.Nodes[node].GPUs[d.UUID]; gpu != nil {
			// HAMi stops using a GPU that left MIG mode with a MIG Pod on it.
			if isMig && gpu.Mode != migMode {
				gpu.Health = false
			}
			gpu.UsedSlots += d.Slots
			gpu.UsedMem += d.Usedmem
			gpu.UsedCores += d.Usedcores
		}
	}
}

// GPUs returns the UUIDs of the NVIDIA GPUs that HAMi allocated to the Pod.
func GPUs(pod *corev1.Pod) ([]string, error) {
	allocated, err := device.DecodePodDevices(map[string]string{nvidiaDevice: allocatedAnnotation}, pod.Annotations)
	var uuids []string
	for _, container := range allocated[nvidiaDevice] {
		for _, d := range container {
			// Before v2.11 HAMi adds the MIG instance: GPU-a[1-0].
			uuid, _, _ := strings.Cut(d.UUID, "[")
			uuids = append(uuids, uuid)
		}
	}
	return uuids, err
}

// refused reports whether the last scheduling cycle found no node for the Pod.
// An allocation from an earlier cycle whose bind failed then stays in the
// annotations. HAMi drops it in Filter and counts it again on the next update of
// the Pod. A retry that passed Filter and is not bound yet looks the same.
func refused(pod *corev1.Pod) bool {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodScheduled {
			return c.Status == corev1.ConditionFalse && c.Reason == corev1.PodReasonUnschedulable
		}
	}
	return false
}

// GPURequests returns one request per container, init containers
// first, or nil when no container requests a GPU.
func (s *Snapshot) GPURequests(pod *corev1.Pod) []device.ContainerDeviceRequest {
	var requests []device.ContainerDeviceRequest
	found := false
	for _, containers := range [][]corev1.Container{pod.Spec.InitContainers, pod.Spec.Containers} {
		for i := range containers {
			request := s.gpuRequest(containers[i].Resources.Limits)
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
func (s *Snapshot) gpuRequest(limits corev1.ResourceList) device.ContainerDeviceRequest {
	value := func(name corev1.ResourceName) int64 {
		return limits.Name(name, resource.DecimalSI).Value()
	}
	if value(s.Config.CountName) == 0 {
		return device.ContainerDeviceRequest{}
	}
	request := device.ContainerDeviceRequest{
		Nums:             value(s.Config.CountName),
		Type:             nvidiaDevice,
		Memreq:           value(s.Config.MemoryName) * max(s.Config.MemoryFactor, 1),
		MemPercentagereq: value(s.Config.MemoryPercentName),
		Coresreq:         s.Config.DefaultCores,
	}
	if _, ok := limits[s.Config.CoreName]; ok {
		request.Coresreq = value(s.Config.CoreName)
	}
	if request.Memreq == 0 && request.MemPercentagereq == 0 {
		request.Memreq = s.Config.DefaultMemory
		if request.Memreq == 0 {
			request.MemPercentagereq = 100
		}
	}
	return request
}
