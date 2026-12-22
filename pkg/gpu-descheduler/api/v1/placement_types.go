// pkg/webhook/gpu-descheduler/api/v1/placement_types.go
package v1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName={"vcp"}
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Node",type=string,JSONPath=`.spec.nodeName`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// HamiPodPlacement is the main type of the CRD
type HamiPodPlacement struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   HamiPodPlacementSpec   `json:"spec,omitempty"`
	Status HamiPodPlacementStatus `json:"status,omitempty"`
}

// HamiPodPlacementSpec is the specification part
type HamiPodPlacementSpec struct {
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=5
	// +kubebuilder:validation:MaxLength=253
	ReqID string `json:"reqID"`

	// +kubebuilder:validation:Required
	PodSelector metav1.LabelSelector `json:"podSelector"`

	// +kubebuilder:validation:Required
	NodeName string `json:"nodeName"`

	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:items:MaxLength=16
	GPUDevices []string `json:"gpuDevices"`

	// EvictPod is a Pod in the same namespace to evict first. If the eviction
	// is refused, the placement fails and the eviction is not retried.
	// +kubebuilder:validation:Optional
	EvictPod string `json:"evictPod,omitempty"`

	// TTLSeconds is how long after its creation the placement may wait for its
	// Pod to be scheduled. Then it fails and the Pod loses its GPU pin. 0 is
	// forever.
	// +kubebuilder:validation:Optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=31536000
	TTLSeconds int64 `json:"ttlSeconds,omitempty"`
}

// AssignmentDetail records the allocation status for each Pod
type AssignmentDetail struct {
	PodName   string `json:"podName"`
	GPUDevice string `json:"gpuDevice"`
}

// HamiPodPlacementStatus is the status part
type HamiPodPlacementStatus struct {
	Phase string `json:"phase,omitempty"`
	// Reason is Expired when ttlSeconds passed.
	Reason            string             `json:"reason,omitempty"`
	AssignmentDetails []AssignmentDetail `json:"assignmentDetails,omitempty"`
	// ConsumedAt is when a Pod used the placement. A placement with it set
	// is not offered again, also after a restart.
	ConsumedAt *metav1.Time `json:"consumedAt,omitempty"`
	// EvictedAt is when the Pod in evictPod was gone.
	EvictedAt *metav1.Time `json:"evictedAt,omitempty"`
	Message   string       `json:"message,omitempty"`
	// MatchedPodName is the Pod that used the placement.
	MatchedPodName string `json:"matchedPodName,omitempty"`
}

// +kubebuilder:object:root=true

// HamiPodPlacementList is the list type
type HamiPodPlacementList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []HamiPodPlacement `json:"items"`
}

func init() {
	// Register types with SchemeBuilder
	SchemeBuilder.Register(&HamiPodPlacement{}, &HamiPodPlacementList{})
}
