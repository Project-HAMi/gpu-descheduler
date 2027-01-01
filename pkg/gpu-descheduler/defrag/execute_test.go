package defrag

import (
	"context"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	placementv1 "gpu-descheduler/pkg/gpu-descheduler/api/v1"
)

const execute = `{"mode":"Execute","interval":"1m","minPending":"2m","maxMovesPerPlan":2,"namespaceSelector":{},
"podSelector":{"matchLabels":{"hami.io/defrag-opt-in":"true"}},"minPodAge":"10m","cooldown":"30m"}`

// chained needs b off GPU 1 before a can leave GPU 0.
func chained() []client.Object {
	objects := append(example()[:3], running("a", 0, 8), running("x", 1, 24), running("b", 1, 6), running("y", 2, 30), blocked("train-0", 30))
	delete(objects[4].GetLabels(), "hami.io/defrag-opt-in")
	delete(objects[6].GetLabels(), "hami.io/defrag-opt-in")
	return objects
}

func executor(t *testing.T, objects ...client.Object) (*Runner, func(why string) []placementv1.HamiPodPlacement) {
	t.Helper()
	kube := hami()
	for _, name := range []string{"a", "b", "task1", "task2", "task3"} {
		kube = append(kube, &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "team-b", UID: types.UID("rs-" + name)},
			Spec: appsv1.ReplicaSetSpec{Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": name}}}})
	}
	r, recorder := newRunner(t, execute, kube, objects...)
	// The API server stamps objects on creation, the fake client does not.
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if obj.GetCreationTimestamp().Time.IsZero() {
				obj.SetCreationTimestamp(metav1.Now())
			}
			return c.Create(ctx, obj, opts...)
		},
	})
	return r, func(why string) []placementv1.HamiPodPlacement {
		t.Helper()
		r.run(context.Background())
		aborted := ""
		for len(recorder.Events) > 0 {
			if event := <-recorder.Events; strings.Contains(event, "DefragAborted") {
				aborted = event
			}
		}
		if (why == "") != (aborted == "") || !strings.Contains(aborted, why) {
			t.Errorf("aborted: got %q, want %q", aborted, why)
		}
		if report, _ := get(t, r); report.Error != "" {
			t.Errorf("error %s", report.Error)
		}
		var list placementv1.HamiPodPlacementList
		if err := r.Client.List(context.Background(), &list); err != nil {
			t.Fatal(err)
		}
		return list.Items
	}
}

func finish(t *testing.T, r *Runner, pl placementv1.HamiPodPlacement, age time.Duration, status placementv1.HamiPodPlacementStatus) {
	t.Helper()
	if err := r.Client.Delete(context.Background(), &pl); err != nil {
		t.Fatal(err)
	}
	pl.ResourceVersion, pl.CreationTimestamp, pl.Status = "", ago(age), status
	if err := r.Client.Create(context.Background(), &pl); err != nil {
		t.Fatal(err)
	}
}

func TestExecuteMovesOnePodAtATime(t *testing.T) {
	r, run := executor(t, chained()...)
	for range 2 { // the second run waits for the first move
		if got := run(""); len(got) != 1 || got[0].Spec.EvictPod != "b" || got[0].Spec.GPUDevices[0] != "gpu-2" || got[0].Labels[blockedLabel] != "train-0" || got[0].Spec.TTLSeconds != 300 {
			t.Fatalf("got %+v, want one move of b to gpu-2", got)
		}
		if report, _ := get(t, r); len(report.Plans) != 1 {
			t.Fatalf("got %+v, want the plan that is carried out", report)
		}
	}
	// b runs on GPU 2 now, so a can go to GPU 1.
	finish(t, r, run("")[0], time.Minute, placementv1.HamiPodPlacementStatus{Phase: "Completed", EvictedAt: ptr.To(ago(time.Minute))})
	var b corev1.Pod
	if err := r.Client.Get(context.Background(), client.ObjectKey{Namespace: "team-b", Name: "b"}, &b); err != nil {
		t.Fatal(err)
	}
	b.Annotations["hami.io/vgpu-devices-allocated"] = "GPU-2,NVIDIA,6144,0:;"
	if err := r.Client.Update(context.Background(), &b); err != nil {
		t.Fatal(err)
	}
	var moved []string
	for _, pl := range run("") {
		moved = append(moved, pl.Spec.EvictPod+">"+pl.Spec.GPUDevices[0])
	}
	if got := strings.Join(moved, " "); len(moved) != 2 || !strings.Contains(got, "a>gpu-1") {
		t.Errorf("got %s", got)
	}
}

func TestExecuteStopsAfterAFailure(t *testing.T) {
	for name, tc := range map[string]struct {
		status placementv1.HamiPodPlacementStatus
		age    time.Duration
		why    string
		moves  int
	}{
		"refused":           {placementv1.HamiPodPlacementStatus{Phase: "Failed", Message: "the budget"}, time.Minute, "the budget", 1},
		"long ago":          {placementv1.HamiPodPlacementStatus{Phase: "Failed"}, time.Hour, "", 2},
		"does not run":      {placementv1.HamiPodPlacementStatus{Phase: "Matched", EvictedAt: ptr.To(ago(11 * time.Minute))}, 12 * time.Minute, "does not run", 1},
		"slow failure":      {placementv1.HamiPodPlacementStatus{Phase: "Failed", Message: "late", EvictedAt: ptr.To(ago(35 * time.Minute))}, time.Hour, "late", 1},
		"starts":            {placementv1.HamiPodPlacementStatus{Phase: "Matched", EvictedAt: ptr.To(ago(9 * time.Minute))}, 12 * time.Minute, "", 1},
		"stuck terminating": {placementv1.HamiPodPlacementStatus{Phase: "Matched"}, 11 * time.Minute, "does not finish", 1},
		"not evicted yet":   {placementv1.HamiPodPlacementStatus{Phase: "Matched"}, 9 * time.Minute, "", 1},
		"no moves for both": {placementv1.HamiPodPlacementStatus{Phase: "Completed"}, time.Minute, "", 1},
	} {
		t.Run(name, func(t *testing.T) {
			r, run := executor(t, chained()...)
			finish(t, r, run("")[0], tc.age, tc.status)
			if got := run(tc.why); len(got) != tc.moves {
				t.Errorf("got %d moves, want %d", len(got), tc.moves)
			}
			run("") // the event comes once
		})
	}
}

func TestExecuteStopsAfterTheMoves(t *testing.T) {
	r, run := executor(t, example()...)
	r.Config.MaxMovesPerPlan = 1
	finish(t, r, run("")[0], time.Minute, placementv1.HamiPodPlacementStatus{Phase: "Completed"})
	if got := run("still blocked"); len(got) != 1 {
		t.Errorf("got %d moves", len(got))
	}
}

// Who may create placements can copy the label.
func TestExecuteDoesNotWaitForAPlacementWithoutALimit(t *testing.T) {
	foreign := &placementv1.HamiPodPlacement{ObjectMeta: metav1.ObjectMeta{Name: "foreign", Namespace: "team-c", Labels: map[string]string{blockedLabel: "x"}}}
	_, run := executor(t, append(chained(), foreign)...)
	if got := run(""); len(got) != 2 {
		t.Errorf("got %d placements, want the foreign one and a move", len(got))
	}
}
