package snapshot

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"testing"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// The files in testdata were captured together from a node with an RTX 3090
// running HAMi v2.11.1, and cut down to the fields the snapshot reads.
type cluster struct {
	client.Reader
	nodes  corev1.NodeList
	pods   corev1.PodList
	quotas corev1.ResourceQuotaList
}

func (c *cluster) List(_ context.Context, list client.ObjectList, _ ...client.ListOption) error {
	switch l := list.(type) {
	case *corev1.NodeList:
		*l = c.nodes
	case *corev1.PodList:
		*l = c.pods
	case *corev1.ResourceQuotaList:
		*l = c.quotas
	}
	return nil
}

func captured(t *testing.T) *cluster {
	t.Helper()
	c := &cluster{}
	for file, into := range map[string]any{"testdata/nodes.json": &c.nodes, "testdata/pods.json": &c.pods} {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(data, into); err != nil {
			t.Fatal(err)
		}
	}
	return c
}

func build(t *testing.T, c *cluster) *Snapshot {
	t.Helper()
	s, err := Build(context.Background(), c, DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestUsageMatchesSchedulerMetrics(t *testing.T) {
	s := build(t, captured(t))
	f, err := os.Open("testdata/metrics.txt")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, err := parser.TextToMetricFamilies(f)
	if err != nil {
		t.Fatal(err)
	}
	for name, value := range map[string]func(*GPU) int64{
		"hami_gpu_memory_limit_bytes": func(g *GPU) int64 { return g.Devmem << 20 },
		// metrics.txt is from a HAMi that freed 1500 MiB when the init container of init-done ended.
		"hami_gpu_memory_allocated_bytes": func(g *GPU) int64 { return (g.UsedMem - 1500) << 20 },
		"hami_gpu_core_limit_ratio":       func(g *GPU) int64 { return g.Devcore },
		"hami_gpu_core_allocated_ratio":   func(g *GPU) int64 { return g.UsedCores },
		"hami_gpu_shared_count":           func(g *GPU) int64 { return g.UsedSlots },
	} {
		metrics := families[name].GetMetric()
		if len(metrics) != 1 {
			t.Fatalf("%s: got %d series, want 1", name, len(metrics))
		}
		labels := map[string]string{}
		for _, l := range metrics[0].GetLabel() {
			labels[l.GetName()] = l.GetValue()
		}
		gpu := s.Nodes[labels["node"]].GPUs[labels["device_uuid"]]
		if gpu == nil {
			t.Fatalf("%s: no GPU for %v", name, labels)
		}
		if got, want := value(gpu), int64(metrics[0].GetGauge().GetValue()); got != want {
			t.Errorf("%s: got %d, scheduler reports %d", name, got, want)
		}
	}
}

func TestGPUFieldsMissingFromMetrics(t *testing.T) {
	gpus := build(t, captured(t)).Nodes["gpu-node-1"].GPUs
	if len(gpus) != 1 {
		t.Fatalf("got %d GPUs, want 1", len(gpus))
	}
	for _, gpu := range gpus {
		if gpu.Count != 10 || gpu.Mode != "hami-core" || !gpu.Health || !gpu.Cordoned {
			t.Errorf("got %+v", gpu)
		}
	}
}

func TestAllocatedPods(t *testing.T) {
	got := map[string]int64{}
	for _, p := range build(t, captured(t)).Allocated {
		got[p.Name] = p.Devices[0].Usedmem
	}
	want := map[string]int64{
		"plain": 4000, "two-containers": 2000, "percentage": 2457, "sidecar": 1200,
		"init-running": 6000, "init-done": 3000, "terminating": 800,
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestPendingPods(t *testing.T) {
	got := map[string][]device.ContainerDeviceRequest{}
	for _, p := range build(t, captured(t)).Pending {
		got[p.Name] = p.Requests
	}
	want := map[string][]device.ContainerDeviceRequest{
		"blocked": {{Nums: 1, Type: "NVIDIA", Memreq: 20000, Coresreq: 30}},
		// Asks for one GPU only. HAMi's webhook added the cores.
		"blocked-default": {{Nums: 1, Type: "NVIDIA", MemPercentagereq: 100, Coresreq: 100}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestPodsNotPendingForAGPU(t *testing.T) {
	for name, change := range map[string]func(*corev1.Pod){
		"no GPU request": func(p *corev1.Pod) { p.Spec.Containers[0].Resources.Limits = nil },
		"bound":          func(p *corev1.Pod) { p.Spec.NodeName = "gpu-node-1" },
		"terminating":    func(p *corev1.Pod) { p.DeletionTimestamp = &metav1.Time{} },
	} {
		c := captured(t)
		c.pods.Items = c.pods.Items[:1] // blocked
		change(&c.pods.Items[0])
		if got := build(t, c).Pending; len(got) != 0 {
			t.Errorf("%s: got %d pending Pods, want 0", name, len(got))
		}
	}
}

// refused.json is a Pod whose bind failed and that Filter then refused.
func TestRefusedPodIsPending(t *testing.T) {
	data, err := os.ReadFile("testdata/refused.json")
	if err != nil {
		t.Fatal(err)
	}
	for reason, wantPending := range map[string]int{
		corev1.PodReasonUnschedulable:  1,
		corev1.PodReasonSchedulerError: 0,
	} {
		c := captured(t)
		c.pods.Items = make([]corev1.Pod, 1)
		if err := json.Unmarshal(data, &c.pods.Items[0]); err != nil {
			t.Fatal(err)
		}
		c.pods.Items[0].Status.Conditions[0].Reason = reason
		s := build(t, c)
		// HAMi can count the old allocation either way, but the Pod runs nowhere.
		if len(s.Pending) != wantPending || len(s.Allocated) != 1 || len(s.Pods["gpu-node-1"]) != 1-wantPending {
			t.Errorf("%s: got %d pending, %d allocated and %d Pods on the node", reason, len(s.Pending), len(s.Allocated), len(s.Pods["gpu-node-1"]))
		}
	}
}

func TestNodesHAMiDoesNotSchedule(t *testing.T) {
	c := captured(t)
	c.nodes.Items[0].Status.Allocatable = nil
	if s := build(t, c); len(s.Nodes) != 0 {
		t.Errorf("node without an allocatable GPU: got %v", s.Nodes)
	}

	c = captured(t)
	c.nodes.Items[0].Annotations[registerAnnotation] = `[{"id":"GPU-a","mode":"remote"},null,{"id":"GPU-b"}]`
	gpus := build(t, c).Nodes["gpu-node-1"].GPUs
	if len(gpus) != 1 || gpus["GPU-b"] == nil {
		t.Errorf("remote and null GPUs: got %v", gpus)
	}
}

func TestInvalidAnnotationsAreSkipped(t *testing.T) {
	c := captured(t)
	c.nodes.Items[0].Annotations[registerAnnotation] = "{"
	for i := range c.pods.Items {
		if c.pods.Items[i].Name == "plain" {
			c.pods.Items[i].Annotations[allocatedAnnotation] = "GPU-a,NVIDIA,x,0:;"
		}
	}
	s := build(t, c)
	if len(s.Nodes) != 0 || len(s.Allocated) != 6 {
		t.Errorf("got %d nodes and %d allocated Pods, want 0 and 6", len(s.Nodes), len(s.Allocated))
	}
}

func TestPodsPerNode(t *testing.T) {
	c := captured(t)
	c.pods.Items = append(c.pods.Items, corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "preempting"},
		Status:     corev1.PodStatus{NominatedNodeName: "gpu-node-1"},
	})
	for i := range c.pods.Items {
		if c.pods.Items[i].Name == "plain" {
			c.pods.Items[i].Spec.NodeName = "" // passed Filter, not bound yet
		}
	}
	s := build(t, c)
	names := map[string]bool{}
	for _, p := range s.Pods["gpu-node-1"] {
		names[p.Name] = true
	}
	if !names["cpu-only"] || !names["plain"] || names["blocked"] || names["finished"] {
		t.Errorf("got Pods %v", names)
	}
	if !s.Nominated["gpu-node-1"] {
		t.Error("the node with a nominated Pod is not marked")
	}
}

func TestQuotas(t *testing.T) {
	c := captured(t)
	for ns, spec := range map[string]corev1.ResourceQuotaSpec{
		"memory": {Hard: corev1.ResourceList{"limits.nvidia.com/gpumem": resource.MustParse("1")}},
		"cores":  {Hard: corev1.ResourceList{"limits.nvidia.com/gpucores": resource.MustParse("1")}},
		"cpu":    {Hard: corev1.ResourceList{"limits.cpu": resource.MustParse("1")}},
		"scoped": {
			Hard:   corev1.ResourceList{"limits.nvidia.com/gpumem": resource.MustParse("1")},
			Scopes: []corev1.ResourceQuotaScope{corev1.ResourceQuotaScopeNotTerminating},
		},
	} {
		c.quotas.Items = append(c.quotas.Items, corev1.ResourceQuota{ObjectMeta: metav1.ObjectMeta{Namespace: ns}, Spec: spec})
	}
	for ns, used := range map[string]string{"exceeded": "3", "used up": "2"} {
		c.quotas.Items = append(c.quotas.Items, corev1.ResourceQuota{ObjectMeta: metav1.ObjectMeta{Namespace: ns}, Status: corev1.ResourceQuotaStatus{
			Hard: corev1.ResourceList{"pods": resource.MustParse("9"), "requests.nvidia.com/gpu": resource.MustParse("2")},
			Used: corev1.ResourceList{"pods": resource.MustParse("1"), "requests.nvidia.com/gpu": resource.MustParse(used)},
		}})
	}
	if got, want := build(t, c).Quotas, map[string]bool{"memory": true, "cores": true, "exceeded": true}; !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestMIGPodOnAGPUThatLeftMIGMode(t *testing.T) {
	c := captured(t)
	for i := range c.pods.Items {
		if c.pods.Items[i].Name == "plain" {
			c.pods.Items[i].Annotations[migAnnotation] = "[]"
		}
	}
	for _, gpu := range build(t, c).Nodes["gpu-node-1"].GPUs {
		if gpu.Health {
			t.Error("the GPU counts as healthy")
		}
	}
}

func TestCheckHealth(t *testing.T) {
	for name, tc := range map[string]struct {
		register, cordon string
		healthy          bool
	}{
		"healthy":                {`[null,{"id":"GPU-a","health":true},{"id":"GPU-b"}]`, "GPU-b", true},
		"unhealthy":              {`[null,{"id":"GPU-a"}]`, "", false},
		"cordoned":               {`[{"id":"GPU-a","health":true}]`, "GPU-a", false},
		"cordoned, not NVIDIA":   {"", "GPU-a", false},
		"registration is broken": {`{`, "", false},
	} {
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{"hami.io/device-cordon": tc.cordon}}}
		if tc.register != "" {
			node.Annotations[registerAnnotation] = tc.register
		}
		if err := CheckHealth(node, "GPU-a"); (err == nil) != tc.healthy {
			t.Errorf("%s: got %v", name, err)
		}
	}
}

func TestConfig(t *testing.T) {
	cfg, err := ParseConfig([]byte(`
nvidia:
  resourceCountName: example.com/gpu
  resourceMemoryName: example.com/mem
  resourceMemoryPercentageName: example.com/percent
  resourceCoreName: example.com/cores
  memoryFactor: 1024
  defaultMemory: 5000
  defaultCores: 20
amd:
  defaultCores: 7
`))
	if err != nil {
		t.Fatal(err)
	}
	s := &Snapshot{Config: cfg}
	for name, tc := range map[string]struct {
		limits map[corev1.ResourceName]string
		want   device.ContainerDeviceRequest
	}{
		"defaults": {nil, device.ContainerDeviceRequest{Memreq: 5000, Coresreq: 20}},
		"factor":   {map[corev1.ResourceName]string{"example.com/mem": "4"}, device.ContainerDeviceRequest{Memreq: 4096, Coresreq: 20}},
		"percent":  {map[corev1.ResourceName]string{"example.com/percent": "50"}, device.ContainerDeviceRequest{MemPercentagereq: 50, Coresreq: 20}},
		"no cores": {map[corev1.ResourceName]string{"example.com/cores": "0"}, device.ContainerDeviceRequest{Memreq: 5000}},
	} {
		limits := corev1.ResourceList{"example.com/gpu": resource.MustParse("1")}
		for k, v := range tc.limits {
			limits[k] = resource.MustParse(v)
		}
		tc.want.Nums, tc.want.Type = 1, "NVIDIA"
		if got := s.gpuRequest(limits); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: got %+v, want %+v", name, got, tc.want)
		}
	}
	if _, err := ParseConfig([]byte("{")); err == nil {
		t.Error("invalid YAML: got no error")
	}
	if cfg, err := ParseConfig(nil); err != nil || cfg != DefaultConfig() {
		t.Errorf("empty config: got %+v, %v", cfg, err)
	}
}
