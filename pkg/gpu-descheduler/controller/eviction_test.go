package controller

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	placementv1 "gpu-descheduler/pkg/gpu-descheduler/api/v1"
	"gpu-descheduler/pkg/gpu-descheduler/cache"
	clusterstate "gpu-descheduler/pkg/gpu-descheduler/cluster_state"
	"gpu-descheduler/pkg/gpu-descheduler/defrag"
)

var placed = metav1.NewTime(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))

type evictionEnv struct {
	t       *testing.T
	client  client.Client
	r       *PlacementReconciler
	evicted []policyv1.Eviction
	refuse  error
	events  *events.FakeRecorder
	// failStatus fails the next status write of this phase.
	failStatus string
}

func newEvictionEnv(t *testing.T, objs ...client.Object) *evictionEnv {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := errors.Join(clientgoscheme.AddToScheme(scheme), placementv1.AddToScheme(scheme)); err != nil {
		t.Fatal(err)
	}
	e := &evictionEnv{t: t, events: events.NewFakeRecorder(10)}
	hasNode := slices.ContainsFunc(objs, func(o client.Object) bool { _, ok := o.(*corev1.Node); return ok })
	if !hasNode {
		objs = append(objs, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "k8s-node01"}})
	}
	e.client = fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).WithStatusSubresource(&placementv1.HamiPodPlacement{}).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceCreate: func(ctx context.Context, c client.Client, _ string, pod, eviction client.Object, _ ...client.SubResourceCreateOption) error {
				if e.refuse != nil {
					return e.refuse
				}
				e.evicted = append(e.evicted, *eviction.(*policyv1.Eviction))
				return c.Delete(ctx, pod)
			},
			SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if pl, ok := obj.(*placementv1.HamiPodPlacement); ok && e.failStatus != "" && pl.Status.Phase == e.failStatus {
					e.failStatus = ""
					return apierrors.NewServiceUnavailable("try again")
				}
				return c.SubResource(sub).Update(ctx, obj, opts...)
			},
		}).Build()
	e.r = &PlacementReconciler{Client: e.client, APIReader: e.client, Cache: cache.InitGlobalCache(), ClusterState: clusterstate.NewFakeClusterState(), ReadHAMi: hamiDefaults, Recorder: e.events}
	e.r.readyAt.Store(1)
	t.Cleanup(func() {
		cache.GetGlobalCache().Clear()
		for _, info := range cache.ListAllConsumedReqIDs() {
			cache.UnmarkReqIDConsumed(info.PlacementNS, info.ReqID)
		}
	})
	return e
}

// reconcile returns the placement afterwards and the error of the reconcile.
func (e *evictionEnv) reconcile(name string) (*placementv1.HamiPodPlacement, error) {
	e.t.Helper()
	key := types.NamespacedName{Namespace: "default", Name: name}
	_, err := e.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key})
	var pl placementv1.HamiPodPlacement
	if getErr := e.client.Get(context.Background(), key, &pl); getErr != nil {
		e.t.Fatal(getErr)
	}
	return &pl, err
}

func (e *evictionEnv) offered(app string) bool {
	return len(e.r.Cache.FindMatchingPlacements("default", map[string]string{"app": app})) > 0
}

func movePlacement(name, reqID, evictPod, app string) *placementv1.HamiPodPlacement {
	return &placementv1.HamiPodPlacement{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", UID: types.UID(name), Generation: 1, CreationTimestamp: placed},
		Spec: placementv1.HamiPodPlacementSpec{
			ReqID: reqID, NodeName: "k8s-node01", GPUDevices: []string{"gpu-0"}, EvictPod: evictPod,
			PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"app": app}},
		},
	}
}

// oldPod was created age before the placement.
func oldPod(name, app string, age time.Duration) *corev1.Pod {
	pod := podWithLabels(name, map[string]string{"app": app})
	pod.UID = types.UID(name + age.String())
	pod.CreationTimestamp = metav1.NewTime(placed.Add(-age))
	return pod
}

func TestEvictionKeepsGraceAndNamesThePod(t *testing.T) {
	pod := oldPod("web-0", "web", time.Hour)
	e := newEvictionEnv(t, movePlacement("move", "move-1", "web-0", "web"), pod)
	if _, err := e.reconcile("move"); err != nil {
		t.Fatal(err)
	}
	if len(e.evicted) != 1 || !e.offered("web") {
		t.Fatalf("%d evictions, want 1, offered to the replacement %v", len(e.evicted), e.offered("web"))
	}
	if o := e.evicted[0].DeleteOptions; o.GracePeriodSeconds != nil || o.Preconditions == nil || *o.Preconditions.UID != pod.UID {
		t.Fatalf("delete options %+v, want the Pod's UID and no grace period", o)
	}

	// A StatefulSet reuses the name.
	if err := e.client.Create(context.Background(), oldPod("web-0", "web", -time.Second)); err != nil {
		t.Fatal(err)
	}
	pl, err := e.reconcile("move")
	if err != nil || pl.Status.Phase != "Pending" || len(e.evicted) != 1 || pl.Generation != 1 || pl.Spec.EvictPod == "" {
		t.Fatalf("phase %q, %d evictions, generation %d, error %v", pl.Status.Phase, len(e.evicted), pl.Generation, err)
	}
}

// HAMi reports no GPUs while its device plugin restarts.
func TestGPUMissingInOldMetrics(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) > 1 {
			_, _ = w.Write([]byte(`hami_node_gpu_overview{node="k8s-node01",device_uuid="GPU-a",device_index="0",device_cores="100",device_memory_limit="10240",device_type="NVIDIA A100"} 0` + "\n"))
		}
	}))
	defer server.Close()
	cs := clusterstate.NewClusterState(server.URL, nil)
	go cs.StartSync(time.Hour)
	defer cs.Stop()
	for !cs.IsReady() {
		time.Sleep(10 * time.Millisecond)
	}
	pl := movePlacement("move", "move-1", "web-0", "web")
	pl.CreationTimestamp = metav1.NewTime(cs.GetLastSyncTime().Add(time.Second))
	e := newEvictionEnv(t, pl, oldPod("web-0", "web", time.Hour))
	e.r.ClusterState = cs
	for deadline := time.Now().Add(10 * time.Second); len(e.evicted) == 0; time.Sleep(50 * time.Millisecond) {
		pl, err := e.reconcile("move")
		if err != nil || pl.Status.Phase == "Failed" || time.Now().After(deadline) {
			t.Fatalf("phase %q, message %q, error %v", pl.Status.Phase, pl.Status.Message, err)
		}
	}
}

func TestEvictionIsNotRepeatedWithAStaleCache(t *testing.T) {
	pod := oldPod("old", "web", time.Hour)
	e := newEvictionEnv(t, movePlacement("move", "move-1", "old", "web"), pod.DeepCopy())
	e.r.Client = interceptor.NewClient(e.client.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if got, ok := obj.(*corev1.Pod); ok && key.Name == "old" {
				pod.DeepCopyInto(got)
				return nil
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	for range 2 {
		if _, err := e.reconcile("move"); err != nil || len(e.evicted) != 1 || len(e.events.Events) != 1 {
			t.Fatalf("%d evictions, %d events, error %v, want one of each", len(e.evicted), len(e.events.Events), err)
		}
	}
}

func TestInterruptedEvictionIsRepeated(t *testing.T) {
	pl := movePlacement("move", "move-1", "old", "web")
	pl.Status.Phase = "EvictingOldPod" // the process ended before the eviction
	e := newEvictionEnv(t, pl, oldPod("old", "web", time.Hour))
	if _, err := e.reconcile("move"); err != nil || len(e.evicted) != 1 {
		t.Fatalf("%d evictions, error %v, want 1", len(e.evicted), err)
	}
}

// The replacement of a Pod evicted before the webhook answers would miss its placement.
func TestEvictionWaitsForTheWebhook(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pl := movePlacement("move", "move-1", "old", "web")
		pl.Status.Phase = "EvictingOldPod"
		e := newEvictionEnv(t, pl, oldPod("old", "web", time.Hour))
		e.r.readyAt.Store(0)
		elected := make(chan struct{})
		close(elected)
		down := errors.New("no certificate")
		ready := e.r.ReadyCheck(elected, func(*http.Request) error { return down })
		for range 2 { // the first one offers the placement
			if _, err := e.reconcile("move"); err != nil || len(e.evicted) != 0 {
				t.Fatalf("%d evictions without the webhook, error %v", len(e.evicted), err)
			}
			if ready(httptest.NewRequest("GET", "/readyz", nil)) == nil {
				t.Fatal("ready without the webhook")
			}
			time.Sleep(2 * webhookDelay)
		}
		down = nil
		for _, step := range []struct {
			wait    time.Duration
			evicted int
		}{{0, 0}, {time.Second, 0}, {webhookDelay, 1}} {
			time.Sleep(step.wait)
			if _, err := e.reconcile("move"); err != nil || len(e.evicted) != step.evicted {
				t.Fatalf("after %v: %d evictions, error %v", step.wait, len(e.evicted), err)
			}
			if err := ready(httptest.NewRequest("GET", "/readyz", nil)); err != nil {
				t.Fatalf("the waiting eviction keeps the webhook from getting ready: %v", err)
			}
		}
	})
}

func TestRefusedEvictionIsReportedAfterAFailedWrite(t *testing.T) {
	e := newEvictionEnv(t, movePlacement("move", "move-1", "old", "web"), oldPod("old", "web", time.Hour))
	e.refuse, e.failStatus = apierrors.NewTooManyRequests("budget", 0), "Failed"
	if _, err := e.reconcile("move"); err == nil {
		t.Fatal("the failed status write was not returned")
	}
	for range 2 {
		if pl, err := e.reconcile("move"); err != nil || pl.Status.Phase != "Failed" || e.offered("web") {
			t.Fatalf("phase %q, offered %v, error %v", pl.Status.Phase, e.offered("web"), err)
		}
	}
}

// The target can fill up between the status write and the repeated eviction.
func TestInterruptedEvictionChecksTheTargetAgain(t *testing.T) {
	pl := movePlacement("move", "move-1", "old", "web")
	pl.Status.Phase, pl.Spec.GPUDevices = "EvictingOldPod", []string{"gpu-7"}
	e := newEvictionEnv(t, pl, oldPod("old", "web", time.Hour))
	if pl, err := e.reconcile("move"); err != nil || pl.Status.Phase != "Failed" || len(e.evicted) != 0 {
		t.Fatalf("status %+v, %d evictions, error %v", pl.Status, len(e.evicted), err)
	}
	if err := e.client.Delete(context.Background(), oldPod("old", "web", time.Hour)); err != nil {
		t.Fatal(err)
	}
	if pl, err := e.reconcile("move"); err != nil || pl.Status.Phase != "Failed" || e.offered("web") {
		t.Fatalf("after the Pod ended: %+v, offered %v, error %v", pl.Status, e.offered("web"), err)
	}
}

func TestUnansweredEvictionIsRepeated(t *testing.T) {
	for _, unanswered := range []error{errors.New("connection reset"), apierrors.NewServiceUnavailable("try again"), apierrors.NewGenericServerResponse(502, "create", schema.GroupResource{}, "old", "", 0, true)} {
		e := newEvictionEnv(t, movePlacement("move", "move-1", "old", "web"), oldPod("old", "web", time.Hour))
		e.refuse = unanswered
		if pl, err := e.reconcile("move"); err == nil || pl.Status.Phase != "EvictingOldPod" {
			t.Fatalf("%v: phase %q, error %v", unanswered, pl.Status.Phase, err)
		}
		e.refuse = nil
		if _, err := e.reconcile("move"); err != nil || len(e.evicted) != 1 {
			t.Fatalf("%v: %d evictions, error %v", unanswered, len(e.evicted), err)
		}
	}
}

func TestEvictionIsReported(t *testing.T) {
	for _, tc := range []struct {
		result, trigger string
		answer          error
	}{
		{"evicted", "manual", nil}, {"evicted", "defrag", nil},
		{"refused", "defrag", apierrors.NewTooManyRequests("budget", 0)},
	} {
		pl := movePlacement("move", "move-1", "old", "web")
		if tc.trigger == "defrag" {
			pl.Labels = map[string]string{defrag.PlanLabel: "plan"}
		}
		e := newEvictionEnv(t, pl, oldPod("old", "web", time.Hour))
		e.refuse = tc.answer
		before := testutil.ToFloat64(evictedPods.WithLabelValues(tc.result, tc.trigger))
		if _, err := e.reconcile("move"); err != nil {
			t.Fatal(err)
		}
		if got := testutil.ToFloat64(evictedPods.WithLabelValues(tc.result, tc.trigger)) - before; got != 1 {
			t.Errorf("%s %s: counted %v", tc.trigger, tc.result, got)
		}
		if got := len(e.events.Events); (got == 1) != (tc.answer == nil) {
			t.Errorf("%s %s: %d events", tc.trigger, tc.result, got)
		}
	}
}

func TestAnswersOfTheEviction(t *testing.T) {
	pods := schema.GroupResource{Resource: "pods"}
	for _, tc := range []struct {
		answer error
		phase  string
		fails  bool
	}{
		{nil, "EvictingOldPod", false},
		{apierrors.NewNotFound(pods, "old"), "EvictingOldPod", false}, // gone already
		{apierrors.NewConflict(pods, "old", errors.New("uid")), "EvictingOldPod", false},
		{apierrors.NewTimeoutError("later", 1), "EvictingOldPod", true},
		{apierrors.NewServerTimeout(pods, "create", 1), "EvictingOldPod", true},
		{apierrors.NewForbidden(pods, "old", errors.New("no")), "Failed", false},
	} {
		e := newEvictionEnv(t, movePlacement("move", "move-1", "old", "web"), oldPod("old", "web", time.Hour))
		e.refuse = tc.answer
		result, err := e.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "move"}})
		var pl placementv1.HamiPodPlacement
		if getErr := e.client.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "move"}, &pl); getErr != nil {
			t.Fatal(getErr)
		}
		// Nothing else looks for the end of the old Pod.
		waits := result.RequeueAfter == 5*time.Second
		if (err != nil) != tc.fails || pl.Status.Phase != tc.phase || waits != (tc.phase == "EvictingOldPod" && !tc.fails) {
			t.Errorf("%v: phase %q, result %+v, error %v", tc.answer, pl.Status.Phase, result, err)
		}
	}
}

// The target must be healthy without an eviction too, and it can recover.
func TestUnhealthyTargetIsNotOffered(t *testing.T) {
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "k8s-node01", Annotations: map[string]string{
		"hami.io/node-nvidia-register": `[{"id":"GPU-1864e608-c5ce-a88f-c536-8e07b15a3743","type":"NVIDIA","health":true}]`,
		"hami.io/device-cordon":        "GPU-1864e608-c5ce-a88f-c536-8e07b15a3743",
	}}}
	e := newEvictionEnv(t, node, movePlacement("move", "move-1", "", "web"))
	if pl, err := e.reconcile("move"); err != nil || pl.Status.Phase != "Failed" || !strings.Contains(pl.Status.Message, "cordoned") || e.offered("web") {
		t.Fatalf("status %+v, offered %v, error %v", pl.Status, e.offered("web"), err)
	}
	delete(node.Annotations, "hami.io/device-cordon")
	if err := e.client.Update(context.Background(), node); err != nil {
		t.Fatal(err)
	}
	if pl, err := e.reconcile("move"); err != nil || pl.Status.Phase != "Pending" || !e.offered("web") {
		t.Fatalf("status %+v, offered %v, error %v", pl.Status, e.offered("web"), err)
	}
}

func TestDuplicateReqIDEvictsOnce(t *testing.T) {
	first, second := movePlacement("b", "same", "old-b", "b"), movePlacement("a", "same", "old-a", "a")
	second.CreationTimestamp = metav1.NewTime(placed.Add(time.Second))
	e := newEvictionEnv(t, first, second, oldPod("old-a", "a", time.Hour), oldPod("old-b", "b", time.Hour))
	for range 2 {
		pl, err := e.reconcile("a")
		if err != nil || pl.Status.Phase != "Failed" || !strings.Contains(pl.Status.Message, "already used by placement default/b") || e.offered("a") {
			t.Fatalf("status %+v, error %v", pl.Status, err)
		}
	}
	if pl, err := e.reconcile("b"); err != nil || pl.Status.Phase != "EvictingOldPod" || len(e.evicted) != 1 {
		t.Fatalf("phase %q, %d evictions, error %v", pl.Status.Phase, len(e.evicted), err)
	}
}

// A newer placement may have taken over the ReqID of a failed one.
func TestFailedPlacementGivesWayToANewerOne(t *testing.T) {
	first, second := movePlacement("a", "same", "", "a"), movePlacement("b", "same", "", "b")
	first.Status.Phase = "Failed"
	second.CreationTimestamp = metav1.NewTime(placed.Add(time.Second))
	e := newEvictionEnv(t, first, second)
	if pl, err := e.reconcile("b"); err != nil || pl.Status.Phase != "Pending" {
		t.Fatalf("status %+v, error %v", pl.Status, err)
	}
	if pl, err := e.reconcile("a"); err != nil || pl.Status.Phase != "Failed" || e.offered("a") {
		t.Fatalf("status %+v, error %v", pl.Status, err)
	}
}

func TestInvalidSelectorDoesNotEvict(t *testing.T) {
	pl := movePlacement("move", "move-1", "old", "web")
	pl.Spec.PodSelector = metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "app", Operator: "In"}}}
	e := newEvictionEnv(t, pl, oldPod("old", "web", time.Hour))
	if pl, err := e.reconcile("move"); err != nil || pl.Status.Phase != "Failed" || len(e.evicted) != 0 {
		t.Fatalf("phase %q, %d evictions, error %v", pl.Status.Phase, len(e.evicted), err)
	}
}

func TestRecreatedPlacementWithUsedReqIDFails(t *testing.T) {
	e := newEvictionEnv(t, movePlacement("move", "move-1", "", "web"))
	if _, err := e.reconcile("move"); err != nil {
		t.Fatal(err)
	}
	e.use("new", "web")
	recreated := movePlacement("move", "move-1", "", "web")
	if err := e.client.Delete(context.Background(), recreated); err != nil {
		t.Fatal(err)
	}
	recreated.UID = "recreated"
	if err := e.client.Create(context.Background(), recreated); err != nil {
		t.Fatal(err)
	}
	if pl, err := e.reconcile("move"); err != nil || pl.Status.Phase != "Failed" || !strings.Contains(pl.Status.Message, "deleted placement") {
		t.Fatalf("status %+v, error %v", pl.Status, err)
	}
}

// The metrics have room for the Pod, HAMi's rules do not: 100 cores need a GPU alone.
func TestEvictionFollowsHAMisRules(t *testing.T) {
	gpus := corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1"), "nvidia.com/gpumem": resource.MustParse("1000"), "nvidia.com/gpucores": resource.MustParse("100")}
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "k8s-node01", Annotations: map[string]string{
			"hami.io/node-nvidia-register": `[{"id":"GPU-1864e608-c5ce-a88f-c536-8e07b15a3743","count":10,"devmem":10240,"devcore":100,"type":"NVIDIA","mode":"hami-core","health":true}]`,
		}},
		Status: corev1.NodeStatus{Allocatable: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("10"), "pods": resource.MustParse("110")}},
	}
	neighbour := oldPod("neighbour", "other", time.Hour)
	neighbour.Annotations = map[string]string{
		"hami.io/vgpu-node":              "k8s-node01",
		"hami.io/vgpu-devices-allocated": "GPU-1864e608-c5ce-a88f-c536-8e07b15a3743,NVIDIA,1000,0:;",
	}
	neighbour.Spec.NodeName = "k8s-node01"
	sick, cordoned := node.DeepCopy(), node.DeepCopy()
	sick.Annotations["hami.io/node-nvidia-register"] = strings.ReplaceAll(sick.Annotations["hami.io/node-nvidia-register"], `"health":true`, `"health":false`)
	cordoned.Annotations["hami.io/device-cordon"] = "GPU-1864e608-c5ce-a88f-c536-8e07b15a3743"
	const id = "GPU-1864e608-c5ce-a88f-c536-8e07b15a3743"
	amd := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "k8s-node01", Annotations: map[string]string{"hami.io/device-cordon": id}}}
	oldMIG := neighbour.DeepCopy() // its GPU left MIG mode
	oldMIG.Annotations["hami.io/vgpu-mig-allocations"] = "[]"
	other := func(pl *placementv1.HamiPodPlacement, _ *corev1.Pod) {
		pl.Spec.PodSelector.MatchLabels["app"] = "other"
	}
	pod := oldPod("old", "web", time.Hour)
	pod.Spec.Containers = []corev1.Container{{Name: "app", Resources: corev1.ResourceRequirements{Limits: gpus, Requests: gpus}}}

	notFound := apierrors.NewNotFound(schema.GroupResource{Resource: "configmaps"}, "hami-scheduler-device")
	for name, tc := range map[string]struct {
		objs    []client.Object
		node    *corev1.Node
		change  func(*placementv1.HamiPodPlacement, *corev1.Pod)
		hami    error
		phase   string
		evicted int
		message string
	}{
		"shared GPU":              {objs: []client.Object{neighbour}, phase: "Failed", message: "no room"},
		"free GPU":                {phase: "EvictingOldPod", evicted: 1},
		"HAMi without its chart":  {objs: []client.Object{neighbour}, hami: notFound, phase: "Failed", message: "no room"},
		"for another workload":    {change: other, phase: "EvictingOldPod", evicted: 1},
		"unhealthy GPU":           {node: sick, change: other, phase: "Failed", message: "unhealthy or cordoned"},
		"cordoned GPU":            {node: cordoned, change: other, phase: "Failed", message: "unhealthy or cordoned"},
		"cordoned AMD GPU":        {node: amd, change: other, phase: "Failed", message: "unhealthy or cordoned"},
		"GPU that left MIG mode":  {objs: []client.Object{oldMIG}, change: other, phase: "Failed", message: "is unhealthy"},
		"scheduler of its own":    {change: func(_ *placementv1.HamiPodPlacement, pod *corev1.Pod) { pod.Spec.SchedulerName = "my-hami" }, phase: "Failed", message: "uses the scheduler my-hami"},
		"HAMi cannot be read now": {hami: errors.New("no running scheduler"), message: "Waiting to evict pod old: no running scheduler"},
	} {
		t.Run(name, func(t *testing.T) {
			pl, old, target := movePlacement("move", "move-1", "old", "web"), pod.DeepCopy(), node.DeepCopy()
			if tc.change != nil {
				tc.change(pl, old)
			}
			if tc.node != nil {
				target = tc.node
			}
			objs := []client.Object{pl, target, old}
			for _, o := range tc.objs {
				objs = append(objs, o.DeepCopyObject().(client.Object))
			}
			e := newEvictionEnv(t, objs...)
			if tc.hami != nil {
				e.r.ReadHAMi = func(context.Context) (defrag.HAMi, error) { return defrag.HAMi{}, tc.hami }
			}
			pl, err := e.reconcile("move")
			if err != nil || pl.Status.Phase != tc.phase || len(e.evicted) != tc.evicted || !strings.Contains(pl.Status.Message, tc.message) {
				t.Fatalf("status %+v, %d evictions, error %v", pl.Status, len(e.evicted), err)
			}
		})
	}
}

// Another tenant must not use up a ReqID, not even with a Pod that claims it did.
func TestReqIDOfAnotherNamespace(t *testing.T) {
	victim, other := movePlacement("move", "move-1", "", "web"), movePlacement("x", "move-1", "", "web")
	other.Namespace, other.CreationTimestamp = "other", metav1.NewTime(placed.Add(-time.Hour))
	forged := podWithLabels("forged", nil)
	forged.Namespace, forged.Annotations = "other", map[string]string{cache.PlacementRefAnnotation: cache.PlacementRef(other)}
	e := newEvictionEnv(t, victim, other, forged)
	for range 2 {
		if pl, err := e.reconcile("move"); err != nil || pl.Status.Phase != "Pending" || !e.offered("web") {
			t.Fatalf("status %+v, offered %v, error %v", pl.Status, e.offered("web"), err)
		}
		if _, err := e.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(other)}); err != nil {
			t.Fatal(err)
		}
	}
}
