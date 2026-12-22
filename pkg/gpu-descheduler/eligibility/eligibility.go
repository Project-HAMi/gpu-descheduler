// Package eligibility decides whether a running Pod may be moved to make room
// for a Pod that is blocked by fragmentation. It reads no cluster state: the
// caller passes everything in, so every rule can be table tested.
package eligibility

import (
	"time"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const (
	// HamiCoreMode mirrors HAMi's pkg/device/nvidia.
	HamiCoreMode = "hami-core"

	// systemCriticalPriority is where Kubernetes' system priority classes start.
	systemCriticalPriority = 2000000000
)

const (
	useUUIDAnnotation = "nvidia.com/use-gpuuuid"
	// placementAnnotation is set by the webhook when it pins a replacement Pod
	// with useUUIDAnnotation.
	placementAnnotation = "hami.placement.com/placement"
	// originalPinAnnotation keeps the pin of the user that the webhook replaced.
	originalPinAnnotation = "hami.placement.com/original-pin"
)

// The pins mirror HAMi's pkg/device/nvidia. A Pod that sets one chose its GPU
// itself, so the planner does not choose another for it.
var pinAnnotations = []string{
	useUUIDAnnotation,
	"nvidia.com/nouse-gpuuuid",
	"nvidia.com/use-gputype",
	"nvidia.com/nouse-gputype",
	"nvidia.com/numa-bind",
	originalPinAnnotation,
}

// Reason says why a Pod may not move. None means it may.
type Reason string

const (
	None                 Reason = ""
	NotOptedIn           Reason = "NotOptedIn"
	NamespaceNotSelected Reason = "NamespaceNotSelected"
	Terminating          Reason = "Terminating"
	InPlacement          Reason = "InPlacement"
	UnsupportedOwner     Reason = "UnsupportedOwner"
	NotReady             Reason = "NotReady"
	TooYoung             Reason = "TooYoung"
	NotSingleGPU         Reason = "NotSingleGPU"
	NotHamiCore          Reason = "NotHamiCore"
	Pinned               Reason = "Pinned"
	SystemCritical       Reason = "SystemCritical"
	HigherPriority       Reason = "HigherPriority"
	DisruptionBudget     Reason = "DisruptionBudget"
	Cooldown             Reason = "Cooldown"
)

// Config holds the operator's limits.
type Config struct {
	// PodSelector selects the Pods that opted in to a restart. Nil selects none.
	PodSelector labels.Selector
	// NamespaceSelector selects the namespaces Pods may move in. Nil selects none.
	NamespaceSelector labels.Selector
	// MinPodAge is how long a Pod has to be Ready before it may move.
	MinPodAge time.Duration
	// Cooldown is how long a workload is left alone after one of its Pods moved.
	Cooldown time.Duration
}

// Device is one GPU a Pod is allocated on.
type Device struct {
	UUID string
	// Mode is the GPU's operating mode from the node registration.
	Mode string
}

// Candidate is a running Pod with what the caller knows about it.
type Candidate struct {
	Pod *corev1.Pod
	// NamespaceLabels are the labels of the Pod's namespace.
	NamespaceLabels map[string]string
	// Devices are the GPUs the Pod is allocated on, over all its containers.
	Devices []Device
	// PDBs are the PodDisruptionBudgets in the Pod's namespace.
	PDBs []policyv1.PodDisruptionBudget
	// LastMove is when a Pod of the same workload last moved. Zero means never.
	LastMove time.Time
	// InPlacement is true when an unfinished placement names the Pod or its workload.
	InPlacement bool
	// WaitsForSibling is true when the controller may not replace the Pod before
	// another Pod is Ready.
	WaitsForSibling bool
}

// Check returns None when the candidate may be moved to make room for blocked.
func Check(cfg Config, c Candidate, blocked *corev1.Pod, now time.Time) Reason {
	pod := c.Pod
	if cfg.PodSelector == nil || !cfg.PodSelector.Matches(labels.Set(pod.Labels)) {
		return NotOptedIn
	}
	if cfg.NamespaceSelector == nil || !cfg.NamespaceSelector.Matches(labels.Set(c.NamespaceLabels)) {
		return NamespaceNotSelected
	}
	if pod.DeletionTimestamp != nil {
		return Terminating
	}
	if c.InPlacement {
		return InPlacement
	}
	if !supportedOwner(pod) {
		return UnsupportedOwner
	}
	readySince, ready := readySince(pod)
	if !ready || c.WaitsForSibling {
		return NotReady
	}
	if now.Sub(readySince) < cfg.MinPodAge {
		return TooYoung
	}
	if len(c.Devices) != 1 {
		return NotSingleGPU
	}
	if c.Devices[0].Mode != HamiCoreMode {
		return NotHamiCore
	}
	_, placed := pod.Annotations[placementAnnotation]
	for _, key := range pinAnnotations {
		if placed && key == useUUIDAnnotation {
			continue
		}
		if _, ok := pod.Annotations[key]; ok {
			return Pinned
		}
	}
	if priority(pod) >= systemCriticalPriority {
		return SystemCritical
	}
	if priority(pod) > priority(blocked) {
		return HigherPriority
	}
	if !disruptionAllowed(pod, c.PDBs) {
		return DisruptionBudget
	}
	if !c.LastMove.IsZero() && now.Sub(c.LastMove) < cfg.Cooldown {
		return Cooldown
	}
	return None
}

// supportedOwner reports whether a controller recreates the Pod after an eviction.
func supportedOwner(pod *corev1.Pod) bool {
	owner := metav1.GetControllerOf(pod)
	if owner == nil {
		return false
	}
	switch schema.FromAPIVersionAndKind(owner.APIVersion, owner.Kind).GroupKind() {
	case schema.GroupKind{Group: "apps", Kind: "ReplicaSet"},
		schema.GroupKind{Group: "apps", Kind: "StatefulSet"},
		schema.GroupKind{Group: "batch", Kind: "Job"}:
		return true
	}
	return false
}

func readySince(pod *corev1.Pod) (time.Time, bool) {
	if pod.Status.Phase != corev1.PodRunning {
		return time.Time{}, false
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady {
			return cond.LastTransitionTime.Time, cond.Status == corev1.ConditionTrue && !cond.LastTransitionTime.IsZero()
		}
	}
	return time.Time{}, false
}

func priority(pod *corev1.Pod) int32 {
	if pod.Spec.Priority == nil {
		return 0
	}
	return *pod.Spec.Priority
}

// disruptionAllowed reports whether the PDB that selects the Pod allows one more
// disruption. The Eviction API refuses a Pod that more than one PDB selects, or
// whose PDB changed after its status was computed. A PDB with a selector that
// does not parse blocks the move.
func disruptionAllowed(pod *corev1.Pod, pdbs []policyv1.PodDisruptionBudget) bool {
	matched := false
	for i := range pdbs {
		pdb := &pdbs[i]
		if pdb.Namespace != pod.Namespace {
			continue
		}
		selector, err := metav1.LabelSelectorAsSelector(pdb.Spec.Selector)
		if err != nil {
			return false
		}
		if !selector.Matches(labels.Set(pod.Labels)) {
			continue
		}
		if matched || pdb.Status.DisruptionsAllowed < 1 || pdb.Status.ObservedGeneration < pdb.Generation {
			return false
		}
		matched = true
	}
	return true
}
