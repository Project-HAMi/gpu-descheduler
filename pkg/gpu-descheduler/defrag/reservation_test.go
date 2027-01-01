package defrag

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	placementv1 "gpu-descheduler/pkg/gpu-descheduler/api/v1"
)

// reserving runs the Runner against a HAMi that answers a reservation with *phase.
func reserving(t *testing.T, r *Runner, phase *string) (created *int, held func() string) {
	t.Helper()
	created = new(int)
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			u, ok := obj.(*unstructured.Unstructured)
			if ok {
				var placements placementv1.HamiPodPlacementList
				if err := c.List(ctx, &placements); err != nil {
					return err
				}
				u.SetAnnotations(map[string]string{"placements": fmt.Sprint(len(placements.Items))})
				u.Object["status"] = map[string]any{"phase": *phase, "message": "GPU GPU-0 has no room"}
			}
			err := c.Create(ctx, obj, opts...)
			if ok && err == nil {
				*created++
			}
			return err
		},
	})
	return created, func() string {
		t.Helper()
		list := &unstructured.UnstructuredList{}
		list.SetGroupVersionKind(reservationKind.GroupVersion().WithKind("GPUReservationList"))
		if err := r.Client.List(context.Background(), list); err != nil {
			t.Fatal(err)
		}
		var all []string
		for _, u := range list.Items {
			spec := u.Object["spec"].(map[string]any)
			all = append(all, fmt.Sprint(u.GetNamespace(), " ", spec["podUID"], " ", spec["devices"], " ", spec["takesOver"], " ", spec["ttlSeconds"],
				" ", u.GetOwnerReferences()[0].Name, " placements before: ", u.GetAnnotations()["placements"]))
		}
		return strings.Join(all, "\n")
	}
}

func TestExecuteReservesTheFreedGPU(t *testing.T) {
	r, run := executor(t, chained()...)
	phase := "Held"
	created, held := reserving(t, r, &phase)
	setFlag(t, r, "--gpu-reservations=true")

	// b moves first, but a is the one that leaves GPU 0.
	const want = "team-a train-0 [map[cores:0 memoryMiB:30720 uuid:GPU-0]] [a] 1500 train-0 placements before: 0"
	moves := run("")
	if got := held(); len(moves) != 1 || got != want {
		t.Fatalf("%d moves, reservation\n%s, want\n%s", len(moves), got, want)
	}

	// It stays while the plan goes on, and goes away with a failure.
	finish(t, r, moves[0], time.Minute, placementv1.HamiPodPlacementStatus{Phase: "Completed", EvictedAt: ptr.To(ago(time.Minute))})
	var b corev1.Pod
	if err := r.Client.Get(context.Background(), client.ObjectKey{Namespace: "team-b", Name: "b"}, &b); err != nil {
		t.Fatal(err)
	}
	b.Annotations["hami.io/vgpu-devices-allocated"] = "GPU-2,NVIDIA,6144,0:;"
	if err := r.Client.Update(context.Background(), &b); err != nil {
		t.Fatal(err)
	}
	run("")
	if got := held(); got != want || *created != 1 {
		t.Fatalf("created %d, reservation\n%s", *created, got)
	}
	for _, pl := range run("") {
		if pl.Status.Phase == "" {
			finish(t, r, pl, time.Minute, placementv1.HamiPodPlacementStatus{Phase: "Failed", Message: "the budget"})
		}
	}
	run("the budget")
	if got := held(); got != "" {
		t.Errorf("still reserved after the failure: %s", got)
	}
}

func TestExecuteMovesNothingWithoutTheReservation(t *testing.T) {
	r, run := executor(t, example()...)
	phase := "Released"
	created, held := reserving(t, r, &phase)
	setFlag(t, r, "--gpu-reservations=true")
	for i := 1; i <= 2; i++ { // the refused one does not block the next try
		if moves := run(""); len(moves) != 0 || *created != i {
			t.Fatalf("%d moves, %d reservations created, want 0 and %d", len(moves), *created, i)
		}
	}
	phase = "Held"
	if moves := run(""); len(moves) != 1 || held() == "" {
		t.Errorf("%d moves, reservation %q", len(moves), held())
	}
}

func TestReservationThatDoesNotFitThePlanIsReplaced(t *testing.T) {
	spec := ReservationSpec{NodeName: "n", Devices: []ReservedDevice{{"GPU-0", 1, 0}}, TakesOver: []types.UID{"a"}}
	for name, tc := range map[string]struct {
		change func(*ReservationSpec)
		phase  string
		want   bool
	}{
		"same":             {func(*ReservationSpec) {}, "Held", true},
		"a Pod left":       {func(s *ReservationSpec) { s.TakesOver = append(s.TakesOver, "b") }, "Held", true},
		"other Pod":        {func(s *ReservationSpec) { s.TakesOver = []types.UID{"b"} }, "Held", false},
		"other GPU":        {func(s *ReservationSpec) { s.Devices[0].UUID = "GPU-1" }, "Held", false},
		"other node":       {func(s *ReservationSpec) { s.NodeName = "m" }, "Held", false},
		"over":             {func(*ReservationSpec) {}, "Released", false},
		"not answered yet": {func(*ReservationSpec) {}, "", true},
	} {
		t.Run(name, func(t *testing.T) {
			old := spec
			old.Devices, old.TakesOver = slices.Clone(spec.Devices), slices.Clone(spec.TakesOver)
			tc.change(&old)
			object, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&old)
			if err != nil {
				t.Fatal(err)
			}
			u := &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{}, "spec": object, "status": map[string]any{"phase": tc.phase}}}
			if got := covers(u, spec); got != tc.want {
				t.Errorf("got %v", got)
			}
		})
	}
}

// setFlag adds a flag to the running HAMi scheduler.
func setFlag(t *testing.T, r *Runner, flag string) {
	t.Helper()
	pods := r.KubeClient.CoreV1().Pods("kube-system")
	p, err := pods.Get(context.Background(), "hami-scheduler-0", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	p.Spec.Containers[1].Command = append(p.Spec.Containers[1].Command, flag)
	if _, err := pods.Update(context.Background(), p, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
}

// A reservation of the same name that holds another GPU must not pass for this one.
func TestReserveReplacesAReservationForOtherGPUs(t *testing.T) {
	ctx := context.Background()
	stale := Reservation("ns", "placement-1")
	stale.Object["spec"] = map[string]any{"nodeName": "n", "devices": []any{map[string]any{"uuid": "GPU-9", "memoryMiB": int64(1), "cores": int64(0)}}}
	stale.Object["status"] = map[string]any{"phase": "Held"}
	c := interceptor.NewClient(fake.NewClientBuilder().WithObjects(stale).Build(), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			obj.(*unstructured.Unstructured).Object["status"] = map[string]any{"phase": "Held"}
			return c.Create(ctx, obj, opts...)
		},
	})
	spec := ReservationSpec{NodeName: "n", Devices: []ReservedDevice{{"GPU-0", 1, 0}}}
	if refusal, err := Reserve(ctx, c, Reservation("ns", "placement-1"), spec); refusal != nil || err != nil {
		t.Fatal(refusal, err)
	}
	got := Reservation("ns", "placement-1")
	if err := c.Get(ctx, client.ObjectKeyFromObject(got), got); err != nil {
		t.Fatal(err)
	}
	if devices, _, _ := unstructured.NestedSlice(got.Object, "spec", "devices"); len(devices) != 1 || devices[0].(map[string]any)["uuid"] != "GPU-0" {
		t.Errorf("the old reservation was kept: %v", devices)
	}
}
