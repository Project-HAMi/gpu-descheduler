package planner

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Project-HAMi/HAMi/pkg/device"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	"gpu-descheduler/pkg/gpu-descheduler/snapshot"
)

var now = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

type cluster struct{ *snapshot.Snapshot }

func newCluster() cluster {
	return cluster{&snapshot.Snapshot{
		Config: snapshot.DefaultConfig(), Nodes: map[string]*snapshot.Node{}, Pods: map[string][]*corev1.Pod{},
		Nominated: map[string]bool{}, Quotas: map[string]bool{},
	}}
}

// node adds a node with GPUs named <node>/gpu-<index> of the given GB.
func (c cluster) node(name string, sizes ...int64) *snapshot.Node {
	n := &snapshot.Node{
		Node: &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}, Status: corev1.NodeStatus{Allocatable: corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("8"), corev1.ResourcePods: resource.MustParse("110"),
		}}},
		GPUs: map[string]*snapshot.GPU{},
	}
	for i, size := range sizes {
		id := fmt.Sprintf("%s/gpu-%d", name, i)
		n.GPUs[id] = &snapshot.GPU{DeviceInfo: device.DeviceInfo{
			ID: id, Index: uint(i), Count: 10, Devmem: size << 10, Devcore: 100, Type: "NVIDIA A100", Mode: "hami-core", Health: true,
		}}
	}
	c.Nodes[name] = n
	return n
}

func newPod(name string, priority int32) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", UID: types.UID(name), Annotations: map[string]string{}},
		Spec:       corev1.PodSpec{SchedulerName: "hami-scheduler", Priority: ptr.To(priority), Containers: []corev1.Container{{Name: "app"}}},
	}
}

func requests(gb, cores int64) []device.ContainerDeviceRequest {
	return []device.ContainerDeviceRequest{{Nums: 1, Type: "NVIDIA", Memreq: gb << 10, Coresreq: cores}}
}

// run adds a Pod that holds gb and cores on the GPU.
func (c cluster) run(name, gpu string, gb, cores int64, priority int32) *snapshot.AllocatedPod {
	node, _, _ := strings.Cut(gpu, "/")
	p := newPod(name, priority)
	p.Spec.NodeName = node
	g := c.Nodes[node].GPUs[gpu]
	g.UsedSlots++
	g.UsedMem += gb << 10
	g.UsedCores += cores
	c.Pods[node] = append(c.Pods[node], p)
	c.Allocated = append(c.Allocated, snapshot.AllocatedPod{
		Pod: p, Node: node, Requests: requests(gb, cores),
		Devices: device.ContainerDevices{{UUID: gpu, Type: "NVIDIA", Usedmem: gb << 10, Usedcores: cores, Slots: 1}},
	})
	return &c.Allocated[len(c.Allocated)-1]
}

// block adds a Pod that is Unschedulable for an hour.
func (c cluster) block(name string, gb, cores int64, priority int32) *snapshot.PendingPod {
	p := newPod(name, priority)
	p.Status.Conditions = []corev1.PodCondition{{
		Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable,
		LastTransitionTime: metav1.NewTime(now.Add(-time.Hour)),
	}}
	c.Pending = append(c.Pending, snapshot.PendingPod{Pod: p, Requests: requests(gb, cores)})
	return &c.Pending[len(c.Pending)-1]
}

// hold gives the pending Pod a share it kept from a failed bind.
func (c cluster) hold(p *corev1.Pod, gpu string, gb int64) {
	node, _, _ := strings.Cut(gpu, "/")
	c.run(p.Name, gpu, gb, 0, 0).Pod = p
	c.Pods[node] = c.Pods[node][:len(c.Pods[node])-1]
}

func anyPod(*snapshot.AllocatedPod, *corev1.Pod) bool { return true }

func plans(cfg Config, c cluster, eligible Eligible) []Plan {
	cfg.SchedulerName = "hami-scheduler"
	plans, _, _ := Find(context.Background(), cfg, c.Snapshot, eligible, now)
	return plans
}

func (c cluster) find(maxMoves int) []string {
	var got []string
	for _, p := range plans(Config{MinPending: time.Minute, MaxMoves: maxMoves}, c, anyPod) {
		got = append(got, p.Blocked.Name+": "+show(p))
	}
	return got
}

func show(p Plan) string {
	var b strings.Builder
	fmt.Fprintf(&b, "free %s", p.Frees)
	for _, m := range p.Moves {
		fmt.Fprintf(&b, ", %s %s>%s", m.Pod.Name, m.From, m.To)
	}
	return b.String()
}

// example is the case from the issue: 12, 12 and 28 of 36 GB are free and a Pod
// needs 30.
func example() cluster {
	c := newCluster()
	c.node("n", 36, 36, 36)
	c.run("task1", "n/gpu-0", 24, 0, 0)
	c.run("task2", "n/gpu-1", 24, 0, 0)
	c.run("task3", "n/gpu-2", 8, 0, 0)
	c.block("train", 30, 0, 0)
	return c
}

const examplePlan = "train: free n/gpu-2, task3 n/gpu-2>n/gpu-0"

func TestExample(t *testing.T) {
	c := example()
	c.node("n", 36, 36, 36, 99).GPUs["n/gpu-3"].Cordoned = true
	for _, p := range c.Allocated {
		c.Nodes["n"].GPUs[p.Devices[0].UUID].UsedMem = p.Devices[0].Usedmem
		c.Nodes["n"].GPUs[p.Devices[0].UUID].UsedSlots = 1
	}
	plans := plans(Config{MinPending: time.Hour}, c, anyPod)
	if len(plans) != 1 || "train: "+show(plans[0]) != examplePlan || plans[0].Node != "n" || plans[0].Moves[0].Mem != 8192 {
		t.Fatalf("got %+v", plans)
	}
	if plans[0].FreeBefore != 28<<10 || plans[0].FreeAfter != 36<<10 {
		t.Errorf("largest free block: got %d and %d MiB", plans[0].FreeBefore, plans[0].FreeAfter)
	}
	// The 24 GB Pods fit on gpu-2 too, but move more memory.
	var alternatives []string
	for _, a := range plans[0].Alternatives {
		alternatives = append(alternatives, show(a))
	}
	want := []string{"free n/gpu-0, task1 n/gpu-0>n/gpu-2", "free n/gpu-1, task2 n/gpu-1>n/gpu-2"}
	if !slices.Equal(alternatives, want) {
		t.Errorf("alternatives: got %v, want %v", alternatives, want)
	}
	if g := c.Nodes["n"].GPUs["n/gpu-2"]; g.UsedMem != 8192 || len(c.Pods["n"]) != 3 {
		t.Error("the snapshot changed")
	}
}

// Its placement expired and the controller took the pin off.
func TestUnpinnedPodIsPlannedFor(t *testing.T) {
	c := example()
	c.Pending[0].Annotations[placementAnnotation] = "n/gpu-1,n"
	if got := plans(Config{}, c, anyPod); len(got) != 1 {
		t.Fatalf("got %+v", got)
	}
}

// kube-scheduler puts no replacement on a node that holds more than it can take.
func TestOvercommittedNode(t *testing.T) {
	for name, tc := range map[string]struct {
		cpu, pods string
		want      int
	}{"room": {"3", "4", 1}, "full": {"3", "3", 0}, "too little CPU": {"2", "110", 0}, "too few Pods": {"3", "2", 0}} {
		c := example()
		c.Nodes["n"].Status.Allocatable = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(tc.cpu), corev1.ResourcePods: resource.MustParse(tc.pods)}
		for _, p := range c.Pods["n"] {
			p.Spec.Containers[0].Resources.Requests = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}
		}
		if got := c.find(1); len(got) != tc.want {
			t.Errorf("%s: got %v", name, got)
		}
	}
}

// Every Pod has such a volume, for its service account.
func TestProjectedVolumeIsNoObstacle(t *testing.T) {
	c := example()
	c.Pending[0].Spec.Volumes = []corev1.Volume{{Name: "token", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{}}}}
	if got := c.find(1); len(got) != 1 {
		t.Errorf("got %v", got)
	}
}

// Every change to the example takes its plan away.
func TestNoPlan(t *testing.T) {
	taint := func(effect corev1.TaintEffect) func(cluster) {
		return func(c cluster) { c.Nodes["n"].Spec.Taints = []corev1.Taint{{Key: "k", Effect: effect}} }
	}
	gpus := func(change func(*snapshot.GPU)) func(cluster) {
		return func(c cluster) {
			for _, g := range c.Nodes["n"].GPUs {
				change(g)
			}
		}
	}
	blocked := func(change func(*corev1.Pod)) func(cluster) {
		return func(c cluster) { change(c.Pending[0].Pod) }
	}
	movable := func(change func(*snapshot.AllocatedPod)) func(cluster) {
		return func(c cluster) {
			for i := range c.Allocated {
				change(&c.Allocated[i])
			}
		}
	}
	repel := func(term corev1.PodAffinityTerm) *corev1.Affinity {
		return &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{term}}}
	}
	everyPod := &metav1.LabelSelector{}
	for name, change := range map[string]func(cluster){
		"pending too short":  blocked(func(p *corev1.Pod) { p.Status.Conditions[0].LastTransitionTime = metav1.NewTime(now) }),
		"no transition time": blocked(func(p *corev1.Pod) { p.Status.Conditions[0].LastTransitionTime = metav1.Time{} }),
		"not Unschedulable":  blocked(func(p *corev1.Pod) { p.Status.Conditions[0].Reason = corev1.PodReasonSchedulerError }),
		"no condition":       blocked(func(p *corev1.Pod) { p.Status.Conditions = nil }),
		"other scheduler":    blocked(func(p *corev1.Pod) { p.Spec.SchedulerName = "default-scheduler" }),
		"nominated":          blocked(func(p *corev1.Pod) { p.Status.NominatedNodeName = "other" }),
		"own placement": blocked(func(p *corev1.Pod) {
			p.Annotations[useUUIDAnnotation], p.Annotations[placementAnnotation] = "n/gpu-2", "n/gpu-2,n"
		}),
		"blocked Pod in quota":    func(c cluster) { c.Pending[0].Namespace = "limited"; c.Quotas["limited"] = true },
		"moved Pods in quota":     func(c cluster) { c.Pending[0].Namespace = "free"; c.Quotas["default"] = true },
		"other node nominated":    func(c cluster) { c.Nominated["n"] = true },
		"two GPUs":                func(c cluster) { c.Pending[0].Requests[0].Nums = 2 },
		"two GPU containers":      func(c cluster) { c.Pending[0].Requests = append(requests(1, 0), c.Pending[0].Requests...) },
		"fits without a move":     func(c cluster) { c.Pending[0].Requests = requests(28, 0) },
		"fits on another node":    func(c cluster) { c.node("m", 36) },
		"needs more than a GPU":   func(c cluster) { c.Pending[0].Requests = requests(37, 0) },
		"nodeSelector":            blocked(func(p *corev1.Pod) { p.Spec.NodeSelector = map[string]string{"a": "b"} }),
		"cordoned node":           func(c cluster) { c.Nodes["n"].Spec.Unschedulable = true },
		"NoSchedule taint":        taint(corev1.TaintEffectNoSchedule),
		"NoExecute taint":         taint(corev1.TaintEffectNoExecute),
		"moved Pods not admitted": movable(func(p *snapshot.AllocatedPod) { p.Spec.NodeSelector = map[string]string{"a": "b"} }),
		"cpu": func(c cluster) {
			cpu := func(q string) corev1.ResourceRequirements {
				return corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(q)}}
			}
			c.Allocated[0].Spec.Containers[0].Resources = cpu("5")
			c.Pending[0].Spec.Containers[0].Resources = cpu("4")
		},
		"Pod count":         func(c cluster) { c.Nodes["n"].Status.Allocatable[corev1.ResourcePods] = resource.MustParse("3") },
		"host network":      blocked(func(p *corev1.Pod) { p.Spec.HostNetwork = true }),
		"host port":         blocked(func(p *corev1.Pod) { p.Spec.Containers[0].Ports = []corev1.ContainerPort{{HostPort: 80}} }),
		"resource claim":    blocked(func(p *corev1.Pod) { p.Spec.ResourceClaims = []corev1.PodResourceClaim{{Name: "a"}} }),
		"scheduling group":  blocked(func(p *corev1.Pod) { p.Spec.SchedulingGroup = &corev1.PodSchedulingGroup{} }),
		"own anti-affinity": blocked(func(p *corev1.Pod) { p.Spec.Affinity = repel(corev1.PodAffinityTerm{}) }),
		"volume claim": blocked(func(p *corev1.Pod) {
			p.Spec.Volumes = []corev1.Volume{{VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{}}}}
		}),
		"ephemeral volume": blocked(func(p *corev1.Pod) {
			p.Spec.Volumes = []corev1.Volume{{VolumeSource: corev1.VolumeSource{Ephemeral: &corev1.EphemeralVolumeSource{}}}}
		}),
		"topology spread": blocked(func(p *corev1.Pod) {
			p.Spec.TopologySpreadConstraints = []corev1.TopologySpreadConstraint{{WhenUnsatisfiable: corev1.DoNotSchedule}}
		}),
		"required affinity": blocked(func(p *corev1.Pod) {
			p.Spec.Affinity = &corev1.Affinity{PodAffinity: &corev1.PodAffinity{RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{}}}}
		}),
		"repelled": func(c cluster) { c.Allocated[0].Spec.Affinity = repel(corev1.PodAffinityTerm{LabelSelector: everyPod}) },
		"repelled by namespace": func(c cluster) {
			c.Allocated[0].Spec.Affinity = repel(corev1.PodAffinityTerm{LabelSelector: everyPod, Namespaces: []string{"x"}, NamespaceSelector: everyPod})
		},
		"MIG":            gpus(func(g *snapshot.GPU) { g.Mode = "mig" }),
		"MPS":            gpus(func(g *snapshot.GPU) { g.Mode = "mps" }),
		"unhealthy":      gpus(func(g *snapshot.GPU) { g.Health = false }),
		"cordoned GPUs":  gpus(func(g *snapshot.GPU) { g.Cordoned = true }),
		"no slots":       gpus(func(g *snapshot.GPU) { g.Count = 1 }),
		"use-gpuuuid":    blocked(func(p *corev1.Pod) { p.Annotations[useUUIDAnnotation] = "other" }),
		"nouse-gputype":  blocked(func(p *corev1.Pod) { p.Annotations[noUseTypeAnnotation] = "a100" }),
		"vgpu-mode":      blocked(func(p *corev1.Pod) { p.Annotations[modeAnnotation] = "mig" }),
		"moved Pod mode": movable(func(p *snapshot.AllocatedPod) { p.Annotations[modeAnnotation] = "mig" }),
		"moved Pod mutex": movable(func(p *snapshot.AllocatedPod) {
			p.Annotations["hami.io/gpu-scheduler-policy"] = "mutex"
		}),
		"moved Pod with two GPUs": movable(func(p *snapshot.AllocatedPod) { p.Devices = append(p.Devices, p.Devices[0]) }),
		"no cores for the moved Pods": func(c cluster) {
			for i := range c.Allocated {
				c.Allocated[i].Requests[0].Coresreq = 60
			}
			for _, g := range c.Nodes["n"].GPUs {
				g.UsedCores = 60
			}
		},
		"moved Pods with affinity": movable(func(p *snapshot.AllocatedPod) {
			p.Spec.Affinity = &corev1.Affinity{PodAffinity: &corev1.PodAffinity{RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{}}}}
		}),
		"moved Pods with topology spread": movable(func(p *snapshot.AllocatedPod) {
			p.Spec.TopologySpreadConstraints = []corev1.TopologySpreadConstraint{{WhenUnsatisfiable: corev1.DoNotSchedule}}
		}),
		"moved Pods with a resource claim": movable(func(p *snapshot.AllocatedPod) { p.Spec.ResourceClaims = []corev1.PodResourceClaim{{Name: "a"}} }),
		"moved Pods in a scheduling group": movable(func(p *snapshot.AllocatedPod) { p.Spec.SchedulingGroup = &corev1.PodSchedulingGroup{} }),
		"exclusive moved Pods":             movable(func(p *snapshot.AllocatedPod) { p.Requests[0].Coresreq = 100 }),
		"cores used up":                    gpus(func(g *snapshot.GPU) { g.UsedCores = 100 }),
	} {
		c := example()
		change(c)
		if got := c.find(3); len(got) != 0 {
			t.Errorf("%s: got %v", name, got)
		}
	}
	c := example()
	c.run("leaving", "n/gpu-2", 28, 0, 0).DeletionTimestamp = ptr.To(metav1.NewTime(now))
	c.Allocated[2].DeletionTimestamp = ptr.To(metav1.NewTime(now))
	if got := c.find(1); len(got) != 0 {
		t.Errorf("terminating Pods free the GPU: got %v", got)
	}
	c = example()
	c.node("m", 36)
	c.Nodes["m"].Status.Allocatable[corev1.ResourcePods] = resource.MustParse("1")
	c.run("leaving", "m/gpu-0", 30, 0, 0).DeletionTimestamp = ptr.To(metav1.NewTime(now))
	if got := c.find(1); len(got) != 0 {
		t.Errorf("a terminating Pod frees the node: got %v", got)
	}
	c = newCluster()
	c.node("n", 36, 36)
	c.run("a", "n/gpu-0", 2, 0, 0)
	c.run("b", "n/gpu-1", 8, 0, 0)
	c.block("train", 35, 0, 0)
	if got := c.find(1); len(got) != 1 {
		t.Errorf("without a refused Pod: got %v", got)
	}
	c.hold(c.block("refused", 99, 0, 0).Pod, "n/gpu-0", 30)
	if got := c.find(1); len(got) != 0 {
		t.Errorf("a refused Pod holds the GPU: got %v", got)
	}
	c = newCluster()
	c.node("n", 36, 36)
	c.run("a", "n/gpu-0", 10, 0, 0)
	c.block("train", 30, 0, 0)
	c.hold(c.block("refused", 99, 0, 0).Pod, "n/gpu-1", 10)
	c.run("b", "n/gpu-1", 10, 0, 0)
	c.Allocated[0].Spec.NodeName = ""
	c.Allocated[2].Spec.NodeName = ""
	if got := c.find(1); len(got) != 0 {
		t.Errorf("Pods without a node cannot move: got %v", got)
	}
	c = newCluster()
	c.node("n", 36, 36)
	c.run("a", "n/gpu-0", 8, 0, 0)
	c.run("b", "n/gpu-1", 12, 0, 0)
	c.block("train", 26, 0, 0)
	c.hold(c.block("refused", 99, 0, 0).Pod, "n/gpu-0", 12)
	if got := c.find(1); len(got) != 0 {
		t.Errorf("it may fit already if HAMi dropped the refused Pod: got %v", got)
	}
	c = example()
	c.Pending[0].Annotations[numaAnnotation] = "true"
	if got := len(plans(Config{}, c, anyPod)); got != 1 {
		t.Errorf("numa-bind: got %d plans, want 1", got)
	}
	if got := plans(Config{GPUPolicy: "topology-aware"}, c, anyPod); len(got) != 0 {
		t.Errorf("numa-bind and topology-aware: got %v", got)
	}
	if got := plans(Config{GPUPolicy: "mutex"}, example(), anyPod); len(got) != 0 {
		t.Errorf("mutex by default: got %v", got)
	}
	if got := plans(Config{}, example(), func(*snapshot.AllocatedPod, *corev1.Pod) bool { return false }); len(got) != 0 {
		t.Errorf("no eligible Pod: got %v", got)
	}
}

func TestUnplanned(t *testing.T) {
	c := example()
	c.block("huge", 99, 0, 0)
	c.block("fits", 4, 0, 0)
	c.block("two GPUs", 4, 0, 0).Requests[0].Nums = 2
	cfg := Config{SchedulerName: "hami-scheduler"}
	plans, unplanned, err := Find(context.Background(), cfg, c.Snapshot, anyPod, now)
	if len(plans) != 1 || len(unplanned) != 2 || unplanned[0].Name != "huge" || unplanned[1].Name != "two GPUs" || err != nil {
		t.Errorf("got %d plans, unplanned %v, %v", len(plans), unplanned, err)
	}

	for name, c := range map[string]cluster{"free": newCluster(), "about to be free": newCluster(), "freed by a plan": newCluster()} {
		switch name {
		case "freed by a plan":
			c.node("n", 24, 24)
			c.run("a", "n/gpu-0", 20, 0, 0)
			c.block("planned", 10, 0, 2).Annotations[useUUIDAnnotation] = "n/gpu-0"
			c.run("b", "n/gpu-1", 4, 0, 0).Spec.NodeName = ""
			c.block("fits", 12, 0, 1).Annotations[useUUIDAnnotation] = "n/gpu-0"
			c.block("full", 12, 0, 0).Annotations[useUUIDAnnotation] = "n/gpu-0"
		case "about to be free":
			c.node("n", 36)
			c.run("a", "n/gpu-0", 16, 0, 0).DeletionTimestamp = ptr.To(metav1.NewTime(now))
			c.block("fits", 20, 0, 1)
			c.block("full", 20, 0, 0)
		default:
			c.node("n", 36)
			c.block("fits", 20, 0, 1)
			c.block("full", 20, 0, 0)
		}
		if _, unplanned, _ := Find(context.Background(), cfg, c.Snapshot, anyPod, now); len(unplanned) != 1 || unplanned[0].Name != "full" {
			t.Errorf("%s: two Pods for one room: unplanned %v", name, unplanned)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	eligible := func(*snapshot.AllocatedPod, *corev1.Pod) bool { cancel(); return true }
	if plans, unplanned, err := Find(ctx, cfg, c.Snapshot, eligible, now); len(plans)+len(unplanned) != 0 || err == nil {
		t.Errorf("canceled: got %v, %v, %v", plans, unplanned, err)
	}
	if _, _, err := Find(&secondCall{Context: context.Background()}, cfg, example().Snapshot, anyPod, now); err == nil {
		t.Error("the search does not look at ctx")
	}
}

// secondCall ends at the second look at it.
type secondCall struct {
	context.Context
	calls int
}

func (c *secondCall) Err() error {
	if c.calls++; c.calls > 1 {
		return context.DeadlineExceeded
	}
	return nil
}

func TestPlans(t *testing.T) {
	for name, tc := range map[string]struct {
		cluster  func() cluster
		maxMoves int
		want     []string
	}{
		"changes that keep the plan": {func() cluster {
			c := example()
			c.Nodes["n"].Spec.Taints = []corev1.Taint{{Key: "a", Effect: corev1.TaintEffectPreferNoSchedule}, {Key: "b", Effect: corev1.TaintEffectNoSchedule}}
			c.Pending[0].Spec.Tolerations = []corev1.Toleration{{Key: "b", Operator: corev1.TolerationOpExists}}
			for i := range c.Allocated {
				c.Allocated[i].Spec.Tolerations = c.Pending[0].Spec.Tolerations
			}
			// HAMi's resources are not on the node, and this anti-affinity is
			// for another namespace.
			c.Pending[0].Spec.Containers[0].Resources.Requests = corev1.ResourceList{"nvidia.com/gpumem": resource.MustParse("30720")}
			c.Allocated[0].Spec.Affinity = &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{
				{LabelSelector: &metav1.LabelSelector{}, Namespaces: []string{"other"}},
			}}}
			// The pin the webhook set on an earlier move is not on the replacement.
			c.Allocated[2].Annotations[useUUIDAnnotation] = "n/gpu-2"
			return c
		}, 1, []string{examplePlan}},
		"best fit": {func() cluster {
			c := newCluster()
			c.node("n", 36, 36, 36)
			c.run("a", "n/gpu-0", 20, 0, 0)
			c.run("b", "n/gpu-1", 26, 0, 0)
			c.run("c", "n/gpu-2", 8, 0, 0)
			c.block("train", 30, 0, 0)
			return c
		}, 1, []string{"train: free n/gpu-2, c n/gpu-2>n/gpu-1"}},
		"lowest priority before least memory": {func() cluster {
			c := example()
			c.Allocated[2].Spec.Priority = ptr.To[int32](5)
			return c
		}, 1, []string{"train: free n/gpu-0, task1 n/gpu-0>n/gpu-2"}},
		"negative priority": {func() cluster {
			c := example()
			c.Allocated[1].Spec.Priority = ptr.To[int32](-5)
			return c
		}, 1, []string{"train: free n/gpu-1, task2 n/gpu-1>n/gpu-2"}},
		"a percentage depends on the target": {func() cluster {
			c := newCluster()
			c.node("n", 40, 80, 24)
			c.run("a", "n/gpu-0", 12, 0, 0).Requests = []device.ContainerDeviceRequest{{Nums: 1, Type: "NVIDIA", MemPercentagereq: 30}}
			c.run("b", "n/gpu-1", 60, 0, 0)
			c.run("c", "n/gpu-2", 1, 0, 0)
			c.block("train", 40, 0, 0)
			return c
		}, 1, []string{"train: free n/gpu-0, a n/gpu-0>n/gpu-2"}},
		"one move is not enough": {twoMoves, 1, nil},
		"two moves":              {twoMoves, 2, []string{"train: free n/gpu-2, a n/gpu-2>n/gpu-0, b n/gpu-2>n/gpu-1"}},
		"room on nodes the Pod cannot use": {func() cluster {
			c := example()
			c.node("cordoned", 36).Spec.Unschedulable = true
			c.node("full", 36).Status.Allocatable[corev1.ResourcePods] = resource.MustParse("0")
			return c
		}, 1, []string{examplePlan}},
		"own share of a failed bind": {func() cluster {
			c := example()
			c.hold(c.Pending[0].Pod, "n/gpu-2", 30)
			return c
		}, 1, []string{examplePlan}},
		"the own share is free for the next plan": {func() cluster {
			c := newCluster()
			c.node("m", 36, 36)
			c.run("a", "m/gpu-0", 8, 0, 0)
			c.run("b", "m/gpu-1", 10, 0, 0)
			c.node("n", 30, 30)
			c.run("d", "n/gpu-0", 5, 0, 0)
			c.run("e", "n/gpu-1", 6, 0, 0)
			c.hold(c.block("first", 36, 0, 9).Pod, "n/gpu-1", 24)
			c.block("second", 30, 0, 0)
			return c
		}, 1, []string{"first: free m/gpu-0, a m/gpu-0>m/gpu-1", "second: free n/gpu-0, d n/gpu-0>n/gpu-1"}},
		"best fit of each move": {func() cluster {
			c := newCluster()
			c.node("n", 36, 36, 36)
			c.run("x", "n/gpu-0", 24, 0, 9)
			c.run("y", "n/gpu-1", 26, 0, 9)
			c.run("a", "n/gpu-2", 8, 0, 0)
			c.run("b", "n/gpu-2", 7, 0, 0)
			c.block("train", 30, 0, 0)
			return c
		}, 2, []string{"train: free n/gpu-2, a n/gpu-2>n/gpu-1, b n/gpu-2>n/gpu-0"}},
		"the target needs room first": {chain, 2, []string{"train: free n/gpu-0, b n/gpu-1>n/gpu-2, a n/gpu-0>n/gpu-1"}},
		"one Pod per workload": {func() cluster {
			c := twoMoves()
			for i := range c.Allocated {
				c.Allocated[i].OwnerReferences = []metav1.OwnerReference{{UID: "rs", Controller: ptr.To(true)}}
			}
			return c
		}, 3, nil},
		"capped at three": {func() cluster {
			c := newCluster()
			c.node("n", 40, 10, 10, 10, 10)
			for i := range 4 {
				c.run(fmt.Sprint("a", i), "n/gpu-0", 10, 0, 0)
			}
			c.block("train", 40, 0, 0)
			return c
		}, 4, nil},
		"plans do not share a target": {func() cluster {
			c := example()
			c.block("train2", 30, 0, 0)
			return c
		}, 1, []string{examplePlan}},
		"higher priority first": {func() cluster {
			c := example()
			c.block("train2", 30, 0, 1)
			return c
		}, 1, []string{strings.Replace(examplePlan, "train", "train2", 1)}},
		"longest pending first": {func() cluster {
			c := example()
			c.block("train2", 30, 0, 0).Status.Conditions[0].LastTransitionTime = metav1.NewTime(now.Add(-2 * time.Hour))
			return c
		}, 1, []string{strings.Replace(examplePlan, "train", "train2", 1)}},
		"plans on two nodes": {func() cluster { return twoNodes("1") }, 1, []string{
			"p1: free m/gpu-0, m-a m/gpu-0>m/gpu-1", "p2: free n/gpu-0, n-a n/gpu-0>n/gpu-1",
		}},
		"plans do not share cpu": {func() cluster {
			c := twoNodes("5")
			delete(c.Nodes, "n")
			c.Allocated = c.Allocated[:2]
			c.Nodes["m"].GPUs["m/gpu-2"] = &snapshot.GPU{DeviceInfo: device.DeviceInfo{ID: "m/gpu-2", Index: 2, Count: 10, Devmem: 36 << 10, Devcore: 100, Mode: "hami-core", Health: true}}
			c.run("m-c", "m/gpu-2", 7, 0, 0)
			c.Nodes["m"].GPUs["m/gpu-1"].Devmem = 48 << 10
			return c
		}, 1, []string{"p1: free m/gpu-2, m-c m/gpu-2>m/gpu-1"}},
		"fits before an earlier plan runs": {func() cluster {
			c := example()
			c.Allocated[0].Requests, c.Allocated[0].Devices[0].Usedmem = requests(14, 0), 14<<10
			c.Nodes["n"].GPUs["n/gpu-0"].UsedMem = 14 << 10
			c.run("small", "n/gpu-0", 10, 0, 0)
			c.block("fits", 12, 0, -1).Annotations[useUUIDAnnotation] = "n/gpu-0"
			return c
		}, 1, []string{examplePlan}},
		"an earlier plan makes room": {func() cluster {
			c := newCluster()
			c.node("n", 24, 20, 24, 24)
			c.run("a", "n/gpu-0", 20, 0, 0)
			c.run("b", "n/gpu-2", 20, 0, 0)
			c.block("first", 10, 0, 1).Annotations[useUUIDAnnotation] = "n/gpu-0"
			c.block("second", 12, 0, 0).Annotations[useUUIDAnnotation] = "n/gpu-0,n/gpu-2"
			return c
		}, 1, []string{"first: free n/gpu-0, a n/gpu-0>n/gpu-1"}},
		"a Pod that fits keeps its room": {func() cluster {
			c := newCluster()
			c.node("n", 36, 36)
			c.run("a", "n/gpu-0", 24, 0, 0)
			c.run("b", "n/gpu-1", 8, 0, 0)
			c.block("fits", 12, 0, 1)
			c.block("train", 30, 0, 0)
			return c
		}, 1, nil},
		"an earlier plan fills the target": {func() cluster {
			c := newCluster()
			c.node("n", 24, 24, 24)
			c.run("a", "n/gpu-0", 20, 0, 0)
			c.run("b", "n/gpu-1", 20, 0, 0)
			c.block("first", 10, 0, 1).Annotations[useUUIDAnnotation] = "n/gpu-0"
			c.block("second", 10, 0, 0).Annotations[useUUIDAnnotation] = "n/gpu-1"
			return c
		}, 1, []string{"first: free n/gpu-0, a n/gpu-0>n/gpu-2"}},
		"one Pod per workload across plans": {func() cluster {
			c := twoNodes("1")
			for i := range c.Allocated {
				c.Allocated[i].OwnerReferences = []metav1.OwnerReference{{UID: "rs", Controller: ptr.To(true)}}
			}
			return c
		}, 1, []string{"p1: free m/gpu-0, m-a m/gpu-0>m/gpu-1"}},
	} {
		if got := tc.cluster().find(tc.maxMoves); !slices.Equal(got, tc.want) {
			t.Errorf("%s: got %q, want %q", name, got, tc.want)
		}
	}
}

func twoMoves() cluster {
	c := newCluster()
	c.node("n", 36, 36, 36)
	c.run("x", "n/gpu-0", 26, 0, 9)
	c.run("y", "n/gpu-1", 27, 0, 9)
	c.run("a", "n/gpu-2", 10, 0, 0)
	c.run("b", "n/gpu-2", 9, 0, 0)
	c.block("train", 30, 0, 0)
	return c
}

func chain() cluster {
	c := newCluster()
	c.node("n", 40, 24, 10)
	c.run("a", "n/gpu-0", 20, 0, 0)
	c.run("b", "n/gpu-1", 8, 0, 0)
	c.block("train", 40, 0, 0)
	return c
}

func twoNodes(cpu string) cluster {
	c := newCluster()
	for _, n := range []string{"m", "n"} {
		c.node(n, 36, 36)
		c.run(n+"-a", n+"/gpu-0", 8, 0, 0)
		c.run(n+"-b", n+"/gpu-1", 24, 0, 0)
	}
	for _, name := range []string{"p1", "p2"} {
		c.block(name, 30, 0, 0).Spec.Containers[0].Resources.Requests = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu)}
	}
	return c
}

// bruteForce tries every order of up to depth moves on one node and returns the
// cheapest cost that lets a Pod with gb and cores fit on GPU free. It shares no
// code with the planner.
type bruteForce struct {
	size, mem, cores, slots []int64
	pods                    []brutePod
	need                    brutePod
	free                    int
	best                    []int64 // moves, priority, memory
}

type brutePod struct {
	gpu                  int
	mem, cores, priority int64
	moved                bool
}

func (b *bruteForce) fits(p brutePod, g int) bool {
	return b.slots[g] < 10 && b.mem[g]+p.mem <= b.size[g] && b.cores[g]+p.cores <= 100 &&
		(p.cores != 0 || b.cores[g] != 100) && (p.cores != 100 || b.slots[g] == 0)
}

func (b *bruteForce) add(p brutePod, g int, sign int64) {
	b.mem[g] += sign * p.mem
	b.cores[g] += sign * p.cores
	b.slots[g] += sign
}

func (b *bruteForce) try(depth int, cost []int64) {
	if b.fits(b.need, b.free) {
		if b.best == nil || slices.Compare(cost, b.best) < 0 {
			b.best = slices.Clone(cost)
		}
		return
	}
	if depth == 0 {
		return
	}
	for i := range b.pods {
		p := &b.pods[i]
		if p.moved {
			continue
		}
		from := p.gpu
		for to := range b.size {
			if to == from || to == b.free || !b.fits(*p, to) {
				continue
			}
			priority := p.priority
			if cost[0] > 0 {
				priority = max(priority, cost[1])
			}
			b.add(*p, from, -1)
			b.add(*p, to, 1)
			p.gpu, p.moved = to, true
			b.try(depth-1, []int64{cost[0] + 1, priority, cost[2] + p.mem})
			b.add(*p, to, -1)
			b.add(*p, from, 1)
			p.gpu, p.moved = from, false
		}
	}
}

func TestNoCheaperPlanExists(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	planned := map[int]int{}
	for i := range 20000 {
		c := newCluster()
		sizes := make([]int64, 2+r.IntN(3))
		for g := range sizes {
			sizes[g] = 12 + 4*r.Int64N(3)
		}
		c.node("n", sizes...)
		b := bruteForce{size: sizes, mem: make([]int64, len(sizes)), cores: make([]int64, len(sizes)), slots: make([]int64, len(sizes))}
		for n := range 2 + r.IntN(6) {
			p := brutePod{gpu: r.IntN(len(sizes)), mem: 1 + r.Int64N(9), cores: 10 * r.Int64N(6), priority: r.Int64N(3)}
			if b.fits(p, p.gpu) {
				b.add(p, p.gpu, 1)
				b.pods = append(b.pods, p)
				c.run(fmt.Sprint("p", n), fmt.Sprint("n/gpu-", p.gpu), p.mem, p.cores, int32(p.priority))
			}
		}
		b.need = brutePod{mem: 6 + r.Int64N(10), cores: []int64{0, 20, 50, 100}[r.IntN(4)]}
		c.block("train", b.need.mem, b.need.cores, 5)

		depth := 1 + r.IntN(3)
		var want [][]int64
		fitsNow := false
		for g := range sizes {
			b.free, b.best = g, nil
			fitsNow = fitsNow || b.fits(b.need, g)
			if b.try(depth, []int64{0, 0, 0}); b.best != nil {
				want = append(want, append(b.best, int64(g)))
			}
		}
		if fitsNow {
			want = nil
		}
		slices.SortFunc(want, func(x, y []int64) int { return slices.Compare(x[:3], y[:3]) })

		var got [][]int64
		for _, plan := range plans(Config{MaxMoves: depth}, c, anyPod) {
			for _, p := range append([]Plan{plan}, plan.Alternatives...) {
				got = append(got, replay(t, c, b.need, p))
			}
			planned[len(plan.Moves)]++
		}
		if len(got) != len(want) {
			t.Fatalf("cluster %d: got %v, brute force %v", i, got, want)
		}
		for k := range got {
			if !slices.Equal(got[k][:3], want[k][:3]) {
				t.Fatalf("cluster %d: got %v, brute force %v", i, got, want)
			}
		}
	}
	if planned[1] < 20 || planned[2] < 20 || planned[3] < 20 {
		t.Errorf("too few plans to compare, by moves: %v", planned)
	}
}

// replay runs the plan move by move and returns its cost.
func replay(t *testing.T, c cluster, need brutePod, plan Plan) []int64 {
	t.Helper()
	b := bruteForce{}
	index := map[string]int{}
	for i := range len(c.Nodes["n"].GPUs) {
		id := fmt.Sprint("n/gpu-", i)
		g := c.Nodes["n"].GPUs[id]
		index[id] = i
		b.size = append(b.size, g.Devmem>>10)
		b.mem = append(b.mem, g.UsedMem>>10)
		b.cores = append(b.cores, g.UsedCores)
		b.slots = append(b.slots, g.UsedSlots)
	}
	cost := []int64{int64(len(plan.Moves)), 0, 0}
	for _, m := range plan.Moves {
		at := slices.IndexFunc(c.Allocated, func(p snapshot.AllocatedPod) bool { return p.Pod == m.Pod })
		d := c.Allocated[at].Devices[0]
		p := brutePod{mem: d.Usedmem >> 10, cores: d.Usedcores}
		if d.UUID != m.From || m.To == plan.Frees || !b.fits(p, index[m.To]) {
			t.Fatalf("move %+v does not fit", m)
		}
		b.add(p, index[m.From], -1)
		b.add(p, index[m.To], 1)
		cost[1] = max(cost[1], int64(*m.Pod.Spec.Priority))
		cost[2] += p.mem
	}
	if !b.fits(need, index[plan.Frees]) {
		t.Fatalf("the blocked Pod does not fit after %s", show(plan))
	}
	return cost
}

type countingContext struct {
	context.Context
	steps int
}

func (c *countingContext) Err() error { c.steps++; return nil }

// A Pod that no plan can help must not use up the time of a run.
func TestHopelessSearchEndsEarly(t *testing.T) {
	for name, load := range map[string]struct {
		pods, gb, wants int64
	}{"needs more moves": {10, 3, 30}, "no target has room": {3, 12, 12}} {
		c := newCluster()
		c.node("n", 36, 36, 36, 36, 36, 36, 36, 36)
		for gpu := range 8 {
			for i := range load.pods {
				c.run(fmt.Sprintf("p%d-%d", gpu, i), fmt.Sprintf("n/gpu-%d", gpu), load.gb, 0, 0)
			}
		}
		c.block("train", load.wants, 0, 0)
		ctx := &countingContext{Context: context.Background()}
		plans, unplanned, err := Find(ctx, Config{MaxMoves: 3, SchedulerName: "hami-scheduler"}, c.Snapshot, anyPod, now)
		if len(plans) != 0 || len(unplanned) != 1 || err != nil || ctx.steps > 100_000 {
			t.Errorf("%s: %d plans, %d unplanned, error %v, %d steps", name, len(plans), len(unplanned), err, ctx.steps)
		}
	}
}
