package controller

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	placementv1 "gpu-descheduler/pkg/gpu-descheduler/api/v1"
	"gpu-descheduler/pkg/gpu-descheduler/cache"
	"gpu-descheduler/pkg/gpu-descheduler/defrag"
)

func TestTargetIsReservedBeforeTheEviction(t *testing.T) {
	const want = "map[cores:0 memoryMiB:8192 uuid:GPU-0]"
	for name, tc := range map[string]struct {
		off   bool
		phase string
		mode  string
		ttl   int64
		// allocated replaces the GPU of the old Pod.
		allocated string
		change    func(*placementv1.HamiPodPlacement)
		reserved  bool
		evicted   int
		message   string
	}{
		"held":              {phase: "Held", reserved: true, evicted: 1},
		"with a limit":      {phase: "Held", ttl: 300, reserved: true, evicted: 1},
		"refused":           {phase: "Released", message: "HAMi does not reserve the GPU: no room"},
		"HAMi without them": {off: true, evicted: 1},
		"MIG":               {mode: "mig", evicted: 1},
		"MPS":               {mode: "mps", evicted: 1},
		"for other Pods": {evicted: 1, change: func(pl *placementv1.HamiPodPlacement) {
			pl.Spec.PodSelector.MatchLabels = map[string]string{"app": "other"}
		}},
		"fewer targets than GPUs": {allocated: "GPU-0,NVIDIA,8192,0:GPU-1,NVIDIA,8192,0:;", evicted: 1},
	} {
		t.Run(name, func(t *testing.T) {
			mode := tc.mode
			if mode == "" {
				mode = "hami-core"
			}
			gpu := func(i int, mode string) string {
				return fmt.Sprintf(`{"id":"GPU-%d","index":%d,"count":10,"devmem":24576,"devcore":100,"type":"NVIDIA","mode":"%s","health":true}`, i, i, mode)
			}
			node := &corev1.Node{}
			node.Name = "k8s-node01"
			node.Annotations = map[string]string{"hami.io/node-nvidia-register": "[" + gpu(0, mode) + "," + gpu(1, "hami-core") + "]"}
			node.Status.Allocatable = corev1.ResourceList{"pods": resource.MustParse("110"), "nvidia.com/gpu": resource.MustParse("20")}
			pod := oldPod("old", "web", time.Hour)
			pod.Annotations = map[string]string{"hami.io/vgpu-node": node.Name, "hami.io/vgpu-devices-allocated": "GPU-1,NVIDIA,8192,0:;"}
			if tc.allocated != "" {
				pod.Annotations["hami.io/vgpu-devices-allocated"] = tc.allocated
			}
			pod.Spec = corev1.PodSpec{NodeName: node.Name, SchedulerName: "hami-scheduler", Containers: []corev1.Container{{Name: "app", Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
				"nvidia.com/gpu": resource.MustParse("1"), "nvidia.com/gpumem": resource.MustParse("8192")}}}}}
			pod.Status.Phase = corev1.PodRunning
			pl := movePlacement("move", "move-1", "old", "web")
			pl.Spec.TTLSeconds = tc.ttl
			if tc.ttl != 0 {
				pl.CreationTimestamp = metav1.Now()
			}
			if tc.change != nil {
				tc.change(pl)
			}
			e := newEvictionEnv(t, node, pod, pl)
			evictedBefore := -1
			e.r.Client = interceptor.NewClient(e.client.(client.WithWatch), interceptor.Funcs{
				Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					if u, ok := obj.(*unstructured.Unstructured); ok {
						evictedBefore = len(e.evicted)
						u.Object["status"] = map[string]any{"phase": tc.phase, "message": "no room"}
					}
					return c.Create(ctx, obj, opts...)
				},
			})
			e.r.ReadHAMi = func(ctx context.Context) (defrag.HAMi, error) {
				hami, err := hamiDefaults(ctx)
				hami.Reservations = !tc.off
				return hami, err
			}

			got, err := e.reconcile("move")
			if err != nil || len(e.evicted) != tc.evicted || !strings.Contains(got.Status.Message, tc.message) {
				t.Fatalf("%d evictions, status %+v, error %v", len(e.evicted), got.Status, err)
			}
			u := reservation(got)
			err = e.client.Get(context.Background(), client.ObjectKeyFromObject(u), u)
			if !tc.reserved {
				if !apierrors.IsNotFound(err) {
					t.Fatalf("got %v, error %v, want no reservation", u, err)
				}
				return
			}
			ttl := int64(3600)
			if tc.ttl != 0 {
				ttl = 2 * tc.ttl
			}
			if err != nil || evictedBefore != 0 {
				t.Fatalf("%d evictions before the reservation, error %v", evictedBefore, err)
			}
			spec := u.Object["spec"].(map[string]any)
			if devices := fmt.Sprint(spec["devices"].([]any)...); devices != want || fmt.Sprint(spec["takesOver"]) != "["+string(pod.UID)+"]" ||
				fmt.Sprint(spec["podSelector"]) != "map[matchLabels:map["+cache.PlacementUIDLabel+":"+string(got.UID)+"]]" || spec["ttlSeconds"] != ttl || u.GetOwnerReferences()[0].Name != "move" {
				t.Errorf("got %v", u)
			}
			// Blocking needs a right on the finalizers of the placement where the API server checks that.
			if u.GetOwnerReferences()[0].BlockOwnerDeletion != nil {
				t.Error("the reservation blocks the deletion of its placement")
			}

			// The replacement goes somewhere else.
			replacement := oldPod("new", "web", -time.Second)
			replacement.Annotations = map[string]string{cache.PlacementRefAnnotation: cache.PlacementRef(got)}
			replacement.Spec.NodeName = "other"
			if err := e.client.Create(context.Background(), replacement); err != nil {
				t.Fatal(err)
			}
			if got, err = e.reconcile("move"); err != nil || got.Status.Phase != "Failed" {
				t.Fatalf("status %+v, error %v", got.Status, err)
			}
			if err := e.client.Get(context.Background(), client.ObjectKeyFromObject(u), u); !apierrors.IsNotFound(err) {
				t.Errorf("still reserved after the failure, error %v", err)
			}
		})
	}
}

func TestReservationEndsWhenTheTargetIsLost(t *testing.T) {
	pl := movePlacement("move", "move-1", "old", "web")
	pl.Spec.GPUDevices = []string{"gpu-9"}
	pl.Status.Phase = "EvictingOldPod"
	e := newEvictionEnv(t, pl)
	u := reservation(pl)
	if err := e.client.Create(context.Background(), u); err != nil {
		t.Fatal(err)
	}
	if got, err := e.reconcile("move"); err != nil || got.Status.Phase != "Failed" {
		t.Fatalf("status %+v, error %v", got.Status, err)
	}
	if err := e.client.Get(context.Background(), client.ObjectKeyFromObject(u), u); !apierrors.IsNotFound(err) {
		t.Errorf("still reserved after the failure, error %v", err)
	}
}
