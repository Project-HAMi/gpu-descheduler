package defrag

import (
	"context"
	"fmt"
	"slices"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"gpu-descheduler/pkg/gpu-descheduler/planner"
)

const (
	// reserveTimeout is how long HAMi may take to answer, it looks every second.
	reserveTimeout = 10 * time.Second
	// maxReservationTTL is the most HAMi accepts.
	maxReservationTTL = time.Hour
)

var reservationKind = schema.GroupVersionKind{Group: "hami.io", Version: "v1alpha1", Kind: "GPUReservation"}

// ReservationSpec is what the descheduler sets of a GPUReservation in HAMi.
type ReservationSpec struct {
	NodeName    string                `json:"nodeName"`
	Devices     []ReservedDevice      `json:"devices"`
	PodUID      types.UID             `json:"podUID,omitempty"`
	PodSelector *metav1.LabelSelector `json:"podSelector,omitempty"`
	TakesOver   []types.UID           `json:"takesOver,omitempty"`
	TTLSeconds  int64                 `json:"ttlSeconds"`
}

type ReservedDevice struct {
	UUID      string `json:"uuid"`
	MemoryMiB int64  `json:"memoryMiB"`
	Cores     int64  `json:"cores"`
}

// Reservation returns an empty GPUReservation.
func Reservation(namespace, name string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(reservationKind)
	u.SetNamespace(namespace)
	u.SetName(name)
	return u
}

// Reserve creates the reservation unless it exists and waits until HAMi holds
// it. It returns a refusal when HAMi does not, and an error when that cannot be
// told right now.
func Reserve(ctx context.Context, c client.Client, u *unstructured.Unstructured, spec ReservationSpec) (refusal, err error) {
	spec.TTLSeconds = min(spec.TTLSeconds, int64(maxReservationTTL.Seconds()))
	if u.Object["spec"], err = runtime.DefaultUnstructuredConverter.ToUnstructured(&spec); err != nil {
		return nil, err
	}
	err = c.Create(ctx, u)
	if apierrors.IsAlreadyExists(err) {
		// Only reuse what still holds what spec asks for, HAMi keeps the old one otherwise.
		old := Reservation(u.GetNamespace(), u.GetName())
		switch err = c.Get(ctx, client.ObjectKeyFromObject(old), old); {
		case apierrors.IsNotFound(err):
			err = c.Create(ctx, u)
		case err != nil:
		case !covers(old, spec):
			if err = client.IgnoreNotFound(c.Delete(ctx, old)); err == nil {
				err = c.Create(ctx, u)
			}
		default:
			err = nil
		}
	}
	if err != nil {
		return nil, fmt.Errorf("reserve the GPU: %w", err)
	}
	var phase, message string
	err = wait.PollUntilContextTimeout(ctx, 200*time.Millisecond, reserveTimeout, true, func(ctx context.Context) (bool, error) {
		err := c.Get(ctx, client.ObjectKeyFromObject(u), u)
		phase, _, _ = unstructured.NestedString(u.Object, "status", "phase")
		message, _, _ = unstructured.NestedString(u.Object, "status", "message")
		return phase != "", err
	})
	if err != nil {
		return nil, fmt.Errorf("wait for HAMi to hold GPUReservation %s/%s: %w", u.GetNamespace(), u.GetName(), err)
	}
	if phase != "Held" {
		return fmt.Errorf("HAMi does not reserve the GPU: %s", message), nil
	}
	return nil, nil
}

// reserveFreed holds the GPU that the plan frees for the blocked Pod. It takes
// over the share of the Pods that leave, so nobody else gets it in between.
func (r *Runner) reserveFreed(ctx context.Context, plan planner.Plan) (refusal, err error) {
	spec := ReservationSpec{
		NodeName: plan.Node, PodUID: plan.Blocked.UID,
		Devices: []ReservedDevice{{plan.Frees, plan.Mem, plan.Cores}},
		// Each move may take twice moveTimeout, then the Pod has to be scheduled.
		TTLSeconds: int64(((2*time.Duration(len(plan.Moves)) + 1) * moveTimeout).Seconds()),
	}
	for _, move := range plan.Moves {
		if move.From == plan.Frees {
			spec.TakesOver = append(spec.TakesOver, move.Pod.UID)
		}
	}
	u := Reservation(plan.Blocked.Namespace, "defrag-"+string(plan.Blocked.UID))
	u.SetLabels(map[string]string{"app.kubernetes.io/managed-by": "gpu-descheduler", blockedLabel: string(plan.Blocked.UID)})
	u.SetOwnerReferences([]metav1.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: plan.Blocked.Name, UID: plan.Blocked.UID}})
	return Reserve(ctx, r.Client, u, spec)
}

// covers reports whether the reservation still holds what spec asks for.
func covers(u *unstructured.Unstructured, spec ReservationSpec) bool {
	var old struct {
		Spec   ReservationSpec `json:"spec"`
		Status struct {
			Phase string `json:"phase"`
		} `json:"status"`
	}
	return runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &old) == nil && old.Status.Phase != "Released" &&
		old.Spec.NodeName == spec.NodeName && slices.Equal(old.Spec.Devices, spec.Devices) &&
		old.Spec.PodUID == spec.PodUID && equality.Semantic.DeepEqual(old.Spec.PodSelector, spec.PodSelector) &&
		!slices.ContainsFunc(spec.TakesOver, func(uid types.UID) bool { return !slices.Contains(old.Spec.TakesOver, uid) })
}

// dropReservations deletes the reservations of blocked Pods that no Pod was
// moved for, or a move failed for.
func (r *Runner) dropReservations(ctx context.Context, h history) error {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(reservationKind.GroupVersion().WithKind(reservationKind.Kind + "List"))
	if err := r.Client.List(ctx, list, client.HasLabels{blockedLabel}); err != nil {
		return fmt.Errorf("list reservations: %w", err)
	}
	for i := range list.Items {
		u := &list.Items[i]
		blocked := types.UID(u.GetLabels()[blockedLabel])
		if h.moves[blocked] > 0 && !h.failed[blocked] {
			continue
		}
		if err := r.Client.Delete(ctx, u); client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("delete a reservation: %w", err)
		}
		klog.InfoS("Auto-defrag gave up a reservation", "reservation", klog.KObj(u))
	}
	return nil
}
