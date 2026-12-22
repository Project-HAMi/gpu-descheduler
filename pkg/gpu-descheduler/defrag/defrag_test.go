package defrag

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	kubefake "k8s.io/client-go/kubernetes/fake"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/yaml"

	placementv1 "gpu-descheduler/pkg/gpu-descheduler/api/v1"
)

const dryRun = `{"mode":"DryRun","interval":"1m","minPending":"2m","maxMovesPerPlan":1,"namespaceSelector":{},
"podSelector":{"matchLabels":{"hami.io/defrag-opt-in":"true"}},"minPodAge":"10m","cooldown":"30m"}`

func ago(d time.Duration) metav1.Time { return metav1.NewTime(time.Now().Add(-d)) }

func pod(namespace, name string, gb int64) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{CreationTimestamp: ago(time.Hour), Name: name, Namespace: namespace, UID: types.UID(name), Labels: map[string]string{"app": name}, Annotations: map[string]string{}},
		Spec: corev1.PodSpec{SchedulerName: "hami-scheduler", Containers: []corev1.Container{{Name: "app", Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
			"nvidia.com/gpu": resource.MustParse("1"), "nvidia.com/gpumem": *resource.NewQuantity(gb<<10, resource.DecimalSI),
		}}}}},
	}
}

func running(name string, gpu int, gb int64) *corev1.Pod {
	p := pod("team-b", name, gb)
	p.Labels["hami.io/defrag-opt-in"] = "true"
	p.OwnerReferences = []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: name, UID: types.UID("rs-" + name), Controller: ptr.To(true)}}
	p.Annotations["hami.io/vgpu-node"] = "gpu-node-1"
	p.Annotations["hami.io/vgpu-devices-allocated"] = fmt.Sprintf("GPU-%d,NVIDIA,%d,0:;", gpu, gb<<10)
	p.Spec.NodeName = "gpu-node-1"
	p.Status = corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: ago(time.Hour)}}}
	return p
}

func blocked(name string, gb int64) *corev1.Pod {
	p := pod("team-a", name, gb)
	p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable, LastTransitionTime: ago(time.Hour)}}
	return p
}

// example is the case from #49: 12, 12 and 28 of 36 GB are free and a Pod needs 30.
func example() []client.Object {
	var gpus []string
	for i := range 3 {
		gpus = append(gpus, fmt.Sprintf(`{"id":"GPU-%d","index":%d,"count":10,"devmem":36864,"devcore":100,"type":"NVIDIA A100","mode":"hami-core","health":true}`, i, i))
	}
	return []client.Object{
		&corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "gpu-node-1", Labels: map[string]string{"gpu": "on"}, Annotations: map[string]string{"hami.io/node-nvidia-register": "[" + strings.Join(gpus, ",") + "]"}},
			Status:     corev1.NodeStatus{Allocatable: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("30"), "pods": resource.MustParse("110")}},
		},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-a"}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-b", Labels: map[string]string{"defrag": "on"}}},
		running("task1", 0, 24), running("task2", 1, 24), running("task3", 2, 8),
		blocked("train-0", 30),
	}
}

func hami(flags ...string) []runtime.Object {
	selector := map[string]string{"hami.io/scheduler-role": "leader"}
	return []runtime.Object{
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "hami-scheduler-device", Namespace: "kube-system"}, Data: map[string]string{"device-config.yaml": "nvidia:\n  memoryFactor: 1\n"}},
		&corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "hami-scheduler", Namespace: "kube-system"}, Spec: corev1.ServiceSpec{Selector: selector}},
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "hami-scheduler-0", Namespace: "kube-system", Labels: selector},
			Spec: corev1.PodSpec{Containers: []corev1.Container{
				{Name: "kube-scheduler", Command: []string{"kube-scheduler", "--scheduler-name=wrong"}},
				{Name: "vgpu-scheduler-extender", Command: append([]string{"scheduler", "--scheduler-name=hami-scheduler", "--gpu-scheduler-policy=spread", "--leader-elect=true", "--device-config-file=/device-config.yaml", "-v=4"}, flags...)},
			}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
		},
	}
}

func newRunner(t *testing.T, config string, hami []runtime.Object, objects ...client.Object) (*Runner, *events.FakeRecorder) {
	t.Helper()
	cfg, err := ParseConfig(config)
	if err != nil {
		t.Fatal(err)
	}
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = placementv1.AddToScheme(scheme)
	recorder := events.NewFakeRecorder(10)
	return &Runner{
		Config: cfg, Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build(),
		KubeClient: kubefake.NewClientset(hami...), Recorder: recorder,
		SchedulerNamespace: "kube-system", SchedulerService: "hami-scheduler",
	}, recorder
}

func get(t *testing.T, r *Runner) (Report, string) {
	t.Helper()
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/defrag/plans", nil))
	var report Report
	if err := json.Unmarshal(w.Body.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	return report, w.Body.String()
}

func TestDryRun(t *testing.T) {
	ctx := context.Background()
	r, recorder := newRunner(t, dryRun, hami(), append(example(), blocked("huge", 99))...)
	if _, body := get(t, r); body != `{"plans":[],"unplanned":[]}`+"\n" {
		t.Errorf("before the first run: got %s", body)
	}
	planned, unplanned := testutil.ToFloat64(plansTotal.WithLabelValues(resultPlanned)), testutil.ToFloat64(plansTotal.WithLabelValues(resultUnplanned))
	r.run(ctx)
	r.run(ctx)

	report, _ := get(t, r)
	if report.LastRun == nil || report.Error != "" || !slices.Equal(report.Unplanned, []string{"team-a/huge"}) || len(report.Plans) != 1 {
		t.Fatalf("got %+v", report)
	}
	id := report.Plans[0].ID
	if !strings.HasPrefix(id, "gpu-node-1-") {
		t.Errorf("id: got %s", id)
	}
	got, _ := json.Marshal(report.Plans[0])
	want := `{"id":"` + id + `","blocked":"team-a/train-0","node":"gpu-node-1","frees":"gpu-2","largestFreeMiB":{"before":28672,"after":36864},` +
		`"moves":[{"pod":"team-b/task3","node":"gpu-node-1","from":"gpu-2","to":"gpu-0","memMiB":8192}],` +
		`"alternatives":[{"node":"gpu-node-1","frees":"gpu-0","moves":1,"memMiB":24576},{"node":"gpu-node-1","frees":"gpu-1","moves":1,"memMiB":24576}]}`
	if string(got) != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	// The second run found the same plan, so it reports nothing new.
	if len(recorder.Events) != 1 {
		t.Errorf("got %d events, want 1", len(recorder.Events))
	}
	if e := <-recorder.Events; !strings.HasPrefix(e, "Normal DefragPlanned") {
		t.Errorf("event: got %s", e)
	}
	count := func(result string) float64 { return testutil.ToFloat64(plansTotal.WithLabelValues(result)) }
	if count(resultPlanned)-planned != 1 || count(resultUnplanned)-unplanned != 1 || testutil.ToFloat64(blockedPods) != 2 {
		t.Errorf("metrics: got %v planned, %v unplanned, %v blocked", count(resultPlanned)-planned, count(resultUnplanned)-unplanned, testutil.ToFloat64(blockedPods))
	}

	// The same GPU is freed by moving another Pod.
	c := r.Client
	if err := c.Delete(ctx, running("task3", 2, 8)); err != nil {
		t.Fatal(err)
	}
	if err := c.Create(ctx, running("task4", 2, 8)); err != nil {
		t.Fatal(err)
	}
	r.run(ctx)
	if report, _ := get(t, r); len(report.Plans) != 1 || report.Plans[0].ID == id || len(recorder.Events) != 1 || count(resultPlanned)-planned != 2 {
		t.Errorf("changed plan: got %+v and %d events", report.Plans, len(recorder.Events))
	}
}

func TestFailedRun(t *testing.T) {
	broken := func(change func(cm *corev1.ConfigMap, svc *corev1.Service, pod *corev1.Pod)) []runtime.Object {
		objects := hami()
		change(objects[0].(*corev1.ConfigMap), objects[1].(*corev1.Service), objects[2].(*corev1.Pod))
		return objects
	}
	for want, objects := range map[string][]runtime.Object{
		"read HAMi's device config": nil,
		"has no device-config.yaml": broken(func(cm *corev1.ConfigMap, _ *corev1.Service, _ *corev1.Pod) { cm.Data = nil }),
		"parse HAMi device config":  broken(func(cm *corev1.ConfigMap, _ *corev1.Service, _ *corev1.Pod) { cm.Data["device-config.yaml"] = "{" }),
		"find HAMi's scheduler":     hami()[:1],
		"selects no Pods":           broken(func(_ *corev1.ConfigMap, svc *corev1.Service, _ *corev1.Pod) { svc.Spec.Selector = nil }),
		"no ready HAMi scheduler ":  hami()[:2],
		"no ready HAMi scheduler":   broken(func(_ *corev1.ConfigMap, _ *corev1.Service, pod *corev1.Pod) { pod.Status.Conditions = nil }),
		"read the flags":            hami("--node-label-selector=x"),
		"scheduler is named other":  hami("--scheduler-name=other"),
	} {
		before := testutil.ToFloat64(plansTotal.WithLabelValues(resultError))
		r, recorder := newRunner(t, dryRun, objects, example()...)
		r.run(context.Background())
		report, _ := get(t, r)
		if !strings.Contains(report.Error, strings.TrimSpace(want)) || len(report.Plans) != 0 || len(recorder.Events) != 0 {
			t.Errorf("%s: got %+v", want, report)
		}
		if !math.IsNaN(testutil.ToFloat64(blockedPods)) {
			t.Errorf("%s: the metric still counts the blocked Pods of an earlier run", want)
		}
		if testutil.ToFloat64(plansTotal.WithLabelValues(resultError)) != before+1 {
			t.Errorf("%s: the error is not counted", want)
		}
	}
}

func TestCanceledRunKeepsWhatWasReported(t *testing.T) {
	r, recorder := newRunner(t, dryRun, hami(), example()...)
	r.run(context.Background())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r.run(ctx) // the fake clients ignore ctx, the planner does not
	if report, _ := get(t, r); !strings.Contains(report.Error, "search for plans") {
		t.Errorf("got %+v", report)
	}
	r.run(context.Background())
	if len(recorder.Events) != 1 {
		t.Errorf("got %d events, want 1", len(recorder.Events))
	}
}

func TestHAMiSettings(t *testing.T) {
	for flag, want := range map[string]int{
		"--v=4":                         1,
		"--gpu-scheduler-policy=mutex":  0,
		"--node-label-selector=gpu=on":  1,
		"--node-label-selector=gpu=off": 0,
	} {
		r, _ := newRunner(t, dryRun, hami(flag), example()...)
		r.run(context.Background())
		if report, _ := get(t, r); len(report.Plans) != want || report.Error != "" {
			t.Errorf("%s: got %+v, want %d plans", flag, report, want)
		}
	}
	objects := hami()
	objects[0].(*corev1.ConfigMap).Data["device-config.yaml"] = "nvidia:\n  memoryFactor: 2\n"
	r, _ := newRunner(t, dryRun, objects, example()...)
	r.run(context.Background())
	if report, _ := get(t, r); len(report.Plans) != 0 {
		t.Errorf("a request of 60 GB fits nowhere: got %+v", report.Plans)
	}
}

func TestEligiblePods(t *testing.T) {
	placement := func(phase string, consumed *metav1.Time, change func(*placementv1.HamiPodPlacement)) client.Object {
		p := &placementv1.HamiPodPlacement{
			ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "team-b", CreationTimestamp: ago(time.Second)},
			Spec:       placementv1.HamiPodPlacementSpec{PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"app": "task3"}}},
			Status:     placementv1.HamiPodPlacementStatus{Phase: phase, ConsumedAt: consumed},
		}
		if change != nil {
			change(p)
		}
		return p
	}
	budget := func(namespace string) client.Object {
		return &policyv1.PodDisruptionBudget{ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: namespace},
			Spec: policyv1.PodDisruptionBudgetSpec{Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "task3"}}}}
	}
	replacement := func(created metav1.Time) client.Object {
		p := running("task3-new", 0, 0)
		p.OwnerReferences[0].UID = "rs-task3"
		p.CreationTimestamp = created
		p.Annotations = map[string]string{placementAnnotation: "GPU-0,gpu-node-1"}
		return p
	}
	waiting := replacement(ago(time.Minute)).(*corev1.Pod)
	waiting.Spec.NodeName, waiting.Status = "", blocked("", 0).Status
	delete(waiting.Annotations, "hami.io/vgpu-node")
	recent, old := ptr.To(ago(time.Minute)), ptr.To(ago(time.Hour))
	other := func(p *placementv1.HamiPodPlacement) { p.Spec.PodSelector.MatchLabels["app"] = "other" }
	for name, tc := range map[string]struct {
		config string
		extra  client.Object
		moves  bool // task3
	}{
		"nothing else":           {dryRun, nil, true},
		"namespace selected":     {strings.Replace(dryRun, `"namespaceSelector":{}`, `"namespaceSelector":{"matchLabels":{"defrag":"on"}}`, 1), nil, true},
		"namespace not selected": {strings.Replace(dryRun, `"namespaceSelector":{}`, `"namespaceSelector":{"matchLabels":{"defrag":"off"}}`, 1), nil, false},
		"budget":                 {dryRun, budget("team-b"), false},
		"budget elsewhere":       {dryRun, budget("team-a"), true},
		"too young":              {strings.Replace(dryRun, `"minPodAge":"10m"`, `"minPodAge":"2h"`, 1), nil, false},
		"new placement":          {dryRun, placement("", nil, nil), false},
		"waiting placement":      {dryRun, placement("Pending", nil, nil), false},
		"evicting it":            {dryRun, placement("EvictingOldPod", nil, func(p *placementv1.HamiPodPlacement) { other(p); p.Spec.EvictPod = "task3" }), false},
		"evicted the Pod before it": {dryRun, placement("Pending", nil, func(p *placementv1.HamiPodPlacement) {
			other(p)
			p.Spec.EvictPod, p.CreationTimestamp = "task3", ago(1000*time.Hour)
		}), true},
		"placement of another Pod":  {dryRun, placement("Pending", nil, other), true},
		"placement elsewhere":       {dryRun, placement("Pending", nil, func(p *placementv1.HamiPodPlacement) { p.Namespace = "team-a" }), true},
		"failed placement":          {dryRun, placement("Failed", nil, nil), true},
		"moved recently":            {dryRun, placement("Completed", recent, nil), false},
		"moved long ago":            {dryRun, placement("Completed", old, nil), true},
		"evicted recently":          {dryRun, placement("Failed", nil, func(p *placementv1.HamiPodPlacement) { p.Status.EvictedAt = recent }), false},
		"evicted long ago":          {dryRun, placement("Failed", nil, func(p *placementv1.HamiPodPlacement) { p.Status.EvictedAt = old }), true},
		"replacement not running":   {dryRun, placement("Matched", old, nil), false},
		"recent replacement exists": {dryRun, replacement(*recent), false},
		"old replacement exists":    {dryRun, replacement(*old), true},
		"replacement is blocked":    {dryRun, waiting, false},
	} {
		objects := example()
		if tc.extra != nil {
			objects = append(objects, tc.extra)
		}
		r, _ := newRunner(t, tc.config, hami(), objects...)
		r.run(context.Background())
		report, _ := get(t, r)
		moves := len(report.Plans) == 1 && report.Plans[0].Moves[0].Pod == "team-b/task3"
		if report.Error != "" || moves != tc.moves {
			t.Errorf("%s: got %+v", name, report)
		}
	}
}

func TestStartRunsUntilDone(t *testing.T) {
	r, _ := newRunner(t, dryRun, hami(), example()...)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error)
	go func() { done <- r.Start(ctx) }()
	for range 100 {
		if r.report.Load() != nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if report, _ := get(t, r); len(report.Plans) != 1 {
		t.Errorf("got %+v", report)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(5 * time.Second):
		t.Error("Start did not return")
	}
}

func TestOnlyGet(t *testing.T) {
	w := httptest.NewRecorder()
	(&Runner{}).ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/defrag/plans", nil))
	if w.Code != http.StatusMethodNotAllowed {
		t.Errorf("got %d", w.Code)
	}
}

func TestParseConfig(t *testing.T) {
	for _, flag := range []string{"", "{}", `{"mode":"Disabled","interval":"0s"}`} {
		if c, err := ParseConfig(flag); err != nil || c.Mode != ModeDisabled {
			t.Errorf("%q: got %+v, %v", flag, c, err)
		}
	}
	for old, changed := range map[string]string{
		`"DryRun"`:                         `"Move"`,
		`"interval":"1m"`:                  `"interval":"0s"`,
		`"minPending":"2m"`:                `"minPending":"-2m"`,
		`"minPodAge":"10m"`:                `"minPodAge":"-1s"`,
		`"cooldown":"30m"`:                 `"cooldown":"-1s"`,
		`"maxMovesPerPlan":1`:              `"maxMovesPerPlan":4`,
		`"maxMovesPerPlan":1,`:             ``,
		`{"hami.io/defrag-opt-in":"true"}`: `{}`,
		`{"matchLabels":{"hami.io/defrag-opt-in":"true"}}`: `null`,
		`"hami.io/defrag-opt-in"`:                          `"not a label"`,
		`"namespaceSelector":{},`:                          ``,
		`:1,"namespaceSelector":{}`:                        `:1,"namespaceSelector":null`,
		`"cooldown":"30m"}`:                                `"cooldown":"30m","namespaceSelector":"namespaceSelector":{"matchLabels":{"not a label":""}}`,
		`{"mode"`:                                          `{"placementTTL":"10m","mode"`,
	} {
		flag := strings.Replace(dryRun, old, changed, 1)
		if c, err := ParseConfig(flag); flag == dryRun || err == nil {
			t.Errorf("%s: got %+v", flag, c)
		}
	}
	for flag, valid := range map[string]bool{execute: true, strings.Replace(execute, `"30m"`, `"9m"`, 1): false} {
		if c, err := ParseConfig(flag); (err == nil) != valid {
			t.Errorf("%s: got %+v, %v", flag, c, err)
		}
	}
}

func TestChartDefaults(t *testing.T) {
	data, err := os.ReadFile("../../../chart/values.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var values struct {
		Defrag map[string]any `json:"defrag"`
	}
	if err := yaml.Unmarshal(data, &values); err != nil {
		t.Fatal(err)
	}
	if values.Defrag["mode"] != ModeDisabled {
		t.Errorf("mode: got %v", values.Defrag["mode"])
	}
	values.Defrag["mode"] = ModeDryRun
	flag, _ := json.Marshal(values.Defrag)
	if _, err := ParseConfig(string(flag)); err != nil {
		t.Error(err)
	}
}

// onlyTask3 lets no other Pod of the example move.
func onlyTask3() []client.Object {
	objects := example()
	delete(objects[3].GetLabels(), "hami.io/defrag-opt-in")
	delete(objects[4].GetLabels(), "hami.io/defrag-opt-in")
	return objects
}

// The controller of an ordered StatefulSet waits for every lower ordinal.
func TestStatefulSetWaitsForLowerOrdinals(t *testing.T) {
	for sibling, want := range map[string]int{"db-9": 0, "db-11": 1} {
		objects := onlyTask3()
		moved, other := objects[5].(*corev1.Pod), running(sibling, 0, 1)
		moved.Name = "db-10"
		moved.Labels["statefulset.kubernetes.io/pod-name"] = moved.Name
		other.Status.Conditions = nil
		for _, p := range []*corev1.Pod{moved, other} {
			p.OwnerReferences = []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "StatefulSet", Name: "db", UID: "db", Controller: ptr.To(true)}}
		}
		sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: "db", Namespace: "team-b", UID: "db"}}
		r, _ := newRunner(t, dryRun, append(hami(), sts), append(objects, other)...)
		r.run(context.Background())
		if report, _ := get(t, r); len(report.Plans) != want {
			t.Errorf("%s is not ready: got %+v, want %d plans", sibling, report, want)
		}
	}
}

// Kueue holds a Pod back with a gate, and the condition keeps the time from then.
func TestMinPendingStartsAfterTheGate(t *testing.T) {
	ctx, now := context.Background(), time.Now()
	r, _ := newRunner(t, dryRun, hami(), example()...)
	c := r.Client
	gate := func(gates ...corev1.PodSchedulingGate) {
		var p corev1.Pod
		if err := c.Get(ctx, client.ObjectKey{Namespace: "team-a", Name: "train-0"}, &p); err != nil {
			t.Fatal(err)
		}
		p.Spec.SchedulingGates = gates
		if err := c.Update(ctx, &p); err != nil {
			t.Fatal(err)
		}
	}
	gate(corev1.PodSchedulingGate{Name: "kueue.x-k8s.io/admission"})
	for i, want := range []int{0, 0, 1} { // minPending is 2m
		report := &Report{}
		if err := r.plan(ctx, report, now.Add(time.Duration(i)*time.Minute)); err != nil || len(report.Plans) != want {
			t.Errorf("minute %d: got %+v, error %v, want %d plans", i, report.Plans, err, want)
		}
		gate()
	}
}

// TestNewPlacement has all the cases.
func TestPodThatIsNotReplacedStays(t *testing.T) {
	for backoffLimit, want := range map[int32]int{0: 0, 1: 1} {
		objects := onlyTask3()
		moved := objects[5].(*corev1.Pod)
		moved.OwnerReferences = []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: "train", UID: "train", Controller: ptr.To(true)}}
		moved.Labels["batch.kubernetes.io/controller-uid"] = "train"
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "train", Namespace: "team-b", UID: "train"},
			Spec: batchv1.JobSpec{Completions: ptr.To[int32](1), BackoffLimit: &backoffLimit}}
		r, _ := newRunner(t, dryRun, append(hami(), job), objects...)
		r.run(context.Background())
		if report, _ := get(t, r); len(report.Plans) != want {
			t.Errorf("backoffLimit %d: got %+v, want %d plans", backoffLimit, report, want)
		}
	}
}

// The placement selects only the moved Pod's replacement, the cooldown is for all.
func TestCooldownOfSiblings(t *testing.T) {
	for owner, want := range map[string]int{"rs-task3": 0, "other": 1} {
		pl := &placementv1.HamiPodPlacement{ObjectMeta: metav1.ObjectMeta{Name: "move", Namespace: "team-b", Labels: map[string]string{ownerLabel: owner}}}
		pl.Spec.PodSelector.MatchLabels = map[string]string{"app": "replacement"}
		pl.Status.Phase, pl.Status.EvictedAt = "Failed", ptr.To(ago(time.Minute))
		r, _ := newRunner(t, dryRun, hami(), append(onlyTask3(), pl)...)
		r.run(context.Background())
		if report, _ := get(t, r); len(report.Plans) != want {
			t.Errorf("%s moved: got %+v, want %d plans", owner, report, want)
		}
	}
}
