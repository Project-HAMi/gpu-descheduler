package defrag

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/kubernetes"

	placementv1 "gpu-descheduler/pkg/gpu-descheduler/api/v1"
)

// NewPlacement returns the placement that moves the Pod to another GPU of its
// node. For a StatefulSet only the Pod's replacement matches it, otherwise any
// new Pod of the workload does.
func NewPlacement(ctx context.Context, c kubernetes.Interface, pod *corev1.Pod, planID string, gpu uint, ttl time.Duration) (*placementv1.HamiPodPlacement, error) {
	selector, err := replacementSelector(ctx, c, pod)
	if err != nil {
		return nil, fmt.Errorf("select the replacement of Pod %s/%s: %w", pod.Namespace, pod.Name, err)
	}
	return &placementv1.HamiPodPlacement{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: "defrag-", Namespace: pod.Namespace,
			Labels: map[string]string{"app.kubernetes.io/managed-by": "gpu-descheduler", "hami.io/defrag-plan": planID},
		},
		Spec: placementv1.HamiPodPlacementSpec{
			ReqID: string(uuid.NewUUID()), PodSelector: *selector, NodeName: pod.Spec.NodeName,
			GPUDevices: []string{fmt.Sprintf("gpu-%d", gpu)}, EvictPod: pod.Name, TTLSeconds: int64(ttl.Seconds()),
		},
	}, nil
}

func replacementSelector(ctx context.Context, c kubernetes.Interface, pod *corev1.Pod) (*metav1.LabelSelector, error) {
	owner := metav1.GetControllerOf(pod)
	if owner == nil {
		return nil, fmt.Errorf("it has no controller")
	}
	var key string
	switch owner.Kind {
	case "ReplicaSet":
		// The selector of a Deployment's ReplicaSet has the pod-template-hash.
		rs, err := c.AppsV1().ReplicaSets(pod.Namespace).Get(ctx, owner.Name, metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		if rs.UID != owner.UID {
			return nil, fmt.Errorf("ReplicaSet %s was replaced", owner.Name)
		}
		return rs.Spec.Selector, nil
	case "StatefulSet":
		key = "statefulset.kubernetes.io/pod-name"
	case "Job":
		key = "batch.kubernetes.io/controller-uid"
	default:
		return nil, fmt.Errorf("its owner is a %s", owner.Kind)
	}
	value := pod.Labels[key]
	if value == "" {
		return nil, fmt.Errorf("it has no label %s", key)
	}
	return &metav1.LabelSelector{MatchLabels: map[string]string{key: value}}, nil
}
