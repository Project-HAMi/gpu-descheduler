// Package planner finds the moves that make room for Pods blocked by GPU
// fragmentation. It evicts nothing.
package planner

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/Project-HAMi/HAMi/pkg/device"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	corev1helpers "k8s.io/component-helpers/scheduling/corev1"

	"gpu-descheduler/pkg/gpu-descheduler/snapshot"
)

const (
	// maxMoves caps Config.MaxMoves.
	maxMoves = 3
	// placementAnnotation marks a replacement on its way to a target GPU.
	placementAnnotation = "hami.placement.com/placement"
)

// Config holds the operator's limits.
type Config struct {
	// MinPending is how long a Pod has to be Unschedulable before it is planned for.
	MinPending time.Duration
	// Gated is when a Pod was last seen with a scheduling gate. Its condition
	// keeps the time from before the gate was removed.
	Gated map[types.UID]time.Time
	// MaxMoves is the most Pods one plan moves, 1 to 3.
	MaxMoves int
	// SchedulerName is the scheduler name HAMi's Pods use.
	SchedulerName string
	// GPUPolicy is the HAMi scheduler's --gpu-scheduler-policy.
	GPUPolicy string
}

// Eligible reports whether pod may move to make room for blocked.
type Eligible func(pod *snapshot.AllocatedPod, blocked *corev1.Pod) bool

// Move restarts a Pod on another GPU of its node.
type Move struct {
	Pod      *corev1.Pod
	From, To string // GPU UUIDs
	Mem      int64  // MiB
}

// Plan makes room for Blocked on the GPU Frees. The moves run in order.
type Plan struct {
	Blocked *corev1.Pod
	Node    string
	Frees   string
	// Mem (MiB) and Cores are what Blocked takes of the GPU.
	Mem, Cores int64
	Moves      []Move
	// FreeBefore and FreeAfter are the largest free block on the node's usable
	// GPUs in MiB, without and with the moves.
	FreeBefore, FreeAfter int64
	// Alternatives free another GPU for the same Pod, best first.
	Alternatives []Plan
}

// Find returns at most one plan per blocked Pod, highest priority first. Plans
// do not share capacity or move the same workload twice. It also returns the
// blocked Pods that got no plan. When ctx ends, it returns what it has.
func Find(ctx context.Context, cfg Config, s *snapshot.Snapshot, eligible Eligible, now time.Time) ([]Plan, []*corev1.Pod, error) {
	nodes, later := simulate(s), settled(s)
	moved := map[types.UID]bool{}
	var plans []Plan
	var unplanned []*corev1.Pod
	for _, blocked := range blockedPods(cfg, s, now) {
		plan, fits := find(ctx, cfg, s, nodes, later, blocked, eligible, moved)
		if err := ctx.Err(); err != nil {
			return plans, unplanned, err
		}
		if plan != nil {
			plans = append(plans, *plan)
		} else if !fits {
			unplanned = append(unplanned, blocked.Pod)
		}
	}
	return plans, unplanned, nil
}

// blockedPods returns the Pods to plan for, in planning order.
func blockedPods(cfg Config, s *snapshot.Snapshot, now time.Time) []snapshot.PendingPod {
	var blocked []snapshot.PendingPod
	for _, p := range s.Pending {
		since, ok := unschedulableSince(p.Pod)
		// The controller takes the pin off when the placement expires.
		pin := p.Annotations[useUUIDAnnotation]
		placed := pin != "" && strings.HasPrefix(p.Annotations[placementAnnotation], pin+",")
		if ok && now.Sub(since) >= cfg.MinPending && now.Sub(cfg.Gated[p.UID]) >= cfg.MinPending && p.Spec.SchedulerName == cfg.SchedulerName && !placed &&
			p.Status.NominatedNodeName == "" && !s.Quotas[p.Namespace] && modelled(cfg.GPUPolicy, s, p.Pod) {
			blocked = append(blocked, p)
		}
	}
	slices.SortStableFunc(blocked, func(a, b snapshot.PendingPod) int {
		sinceA, _ := unschedulableSince(a.Pod)
		sinceB, _ := unschedulableSince(b.Pod)
		return cmp.Or(
			cmp.Compare(corev1helpers.PodPriority(b.Pod), corev1helpers.PodPriority(a.Pod)),
			sinceA.Compare(sinceB),
			cmp.Compare(a.Namespace, b.Namespace),
			cmp.Compare(a.Name, b.Name),
		)
	})
	return blocked
}

func unschedulableSince(pod *corev1.Pod) (time.Time, bool) {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodScheduled {
			return c.LastTransitionTime.Time, c.Status == corev1.ConditionFalse &&
				c.Reason == corev1.PodReasonUnschedulable && !c.LastTransitionTime.IsZero()
		}
	}
	return time.Time{}, false
}

// node is the simulated state of a node. Plans change it, the snapshot stays.
type node struct {
	*corev1.Node
	gpus    []*snapshot.GPU // by index
	pods    []*pod          // a replacement could run here
	running []*corev1.Pod
}

type pod struct {
	*snapshot.AllocatedPod
	request device.ContainerDeviceRequest
	gpu     *snapshot.GPU
	used    usage
}

func (p *pod) place(gpu *snapshot.GPU, used usage) {
	release(p.gpu, p.used)
	p.gpu, p.used = gpu, used
	charge(gpu, used)
}

func simulate(s *snapshot.Snapshot) []*node {
	var nodes []*node
	for _, name := range slices.Sorted(maps.Keys(s.Nodes)) {
		n := &node{Node: s.Nodes[name].Node, running: slices.Clone(s.Pods[name])}
		for _, g := range s.Nodes[name].GPUs {
			gpu := *g
			n.gpus = append(n.gpus, &gpu)
		}
		free := n.freeRequests()
		slices.SortFunc(n.gpus, func(a, b *snapshot.GPU) int {
			return cmp.Or(cmp.Compare(a.Index, b.Index), cmp.Compare(a.ID, b.ID))
		})
		for i := range s.Allocated {
			if p := &s.Allocated[i]; p.Node == name {
				n.add(s, p, free)
			}
		}
		slices.SortFunc(n.pods, func(a, b *pod) int {
			return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name))
		})
		nodes = append(nodes, n)
	}
	return nodes
}

// settled simulates the nodes without the Pods that are about to give their GPU
// share back: terminating ones, and pending ones that hold it from a failed bind.
func settled(s *snapshot.Snapshot) []*node {
	pending := map[types.UID]bool{}
	for _, p := range s.Pending {
		pending[p.UID] = true
	}
	nodes := simulate(s)
	for _, n := range nodes {
		n.running = slices.DeleteFunc(n.running, func(p *corev1.Pod) bool { return p.DeletionTimestamp != nil })
		for i := range s.Allocated {
			if p := &s.Allocated[i]; p.DeletionTimestamp != nil || pending[p.UID] {
				for _, gpu := range n.gpus {
					release(gpu, held(p, gpu))
				}
			}
		}
	}
	return nodes
}

// held returns what the Pod holds on the GPU.
func held(p *snapshot.AllocatedPod, gpu *snapshot.GPU) usage {
	var u usage
	for _, d := range p.Devices {
		if d.UUID == gpu.ID {
			u = usage{d.Slots, d.Usedmem, d.Usedcores}
		}
	}
	return u
}

// add keeps the Pod if a replacement could run on this node.
func (n *node) add(s *snapshot.Snapshot, p *snapshot.AllocatedPod, free corev1.ResourceList) {
	request, single := singleGPU(p.Requests)
	// Before it is bound there is nothing to restart. A quota that was lowered
	// may refuse the replacement.
	if !single || p.Spec.NodeName == "" || len(p.Devices) != 1 || s.Quotas[p.Namespace] || !replaceable(p.Pod) || !admits(n.Node, p.Pod) || !fitsAgain(s.Config, p.Pod, free) {
		return
	}
	for _, gpu := range n.gpus {
		if gpu.ID == p.Devices[0].UUID {
			n.pods = append(n.pods, &pod{AllocatedPod: p, request: request, gpu: gpu, used: held(p, gpu)})
		}
	}
}

// singleGPU returns the request of the only container that asks for a GPU, when
// it asks for one.
func singleGPU(requests []device.ContainerDeviceRequest) (device.ContainerDeviceRequest, bool) {
	var single device.ContainerDeviceRequest
	for _, r := range requests {
		if r.Nums == 0 {
			continue
		}
		if single.Nums > 0 {
			return single, false
		}
		single = r
	}
	return single, single.Nums == 1
}

// find returns the plan for one Pod, or whether it fits without one.
func find(ctx context.Context, cfg Config, s *snapshot.Snapshot, nodes, later []*node, blocked snapshot.PendingPod, eligible Eligible, moved map[types.UID]bool) (plan *Plan, fitsAlready bool) {
	request, single := singleGPU(blocked.Requests)
	if !single {
		return nil, false
	}
	var own *snapshot.AllocatedPod
	for i := range s.Allocated {
		if s.Allocated[i].UID == blocked.UID {
			own = &s.Allocated[i]
		}
	}
	// take moves the blocked Pod to a GPU, so that no other Pod counts on the room.
	take := func(n *node, gpu *snapshot.GPU) {
		if own != nil {
			for _, n := range nodes {
				for _, gpu := range n.gpus {
					release(gpu, held(own, gpu))
				}
			}
		}
		charge(gpu, needs(request, gpu))
		n.running = append(n.running, blocked.Pod)
	}
	// It is not blocked by fragmentation if it fits now or will without a move.
	for i, n := range later {
		if !admits(n.Node, blocked.Pod) || !fitsRequests(s.Config, n, blocked.Pod) {
			continue
		}
		for j, gpu := range n.gpus {
			if selects(blocked.Pod, gpu) && fits(cfg.GPUPolicy, blocked.Pod, request, gpu) {
				take(nodes[i], nodes[i].gpus[j])
				charge(gpu, needs(request, gpu))
				n.running = append(n.running, blocked.Pod)
				return nil, true
			}
		}
	}
	var searches []*search
	for _, n := range nodes {
		if !admits(n.Node, blocked.Pod) || !fitsRequests(s.Config, n, blocked.Pod) {
			continue
		}
		var pods []*pod
		for _, p := range n.pods {
			if eligible(p.AllocatedPod, blocked.Pod) {
				pods = append(pods, p)
			}
		}
		for _, gpu := range n.gpus {
			if !selects(blocked.Pod, gpu) {
				continue
			}
			search := &search{ctx: ctx, policy: cfg.GPUPolicy, node: n, pods: pods, free: gpu, blocked: blocked.Pod, request: request, moved: maps.Clone(moved)}
			if own != nil {
				search.own = held(own, gpu)
			}
			// An earlier plan already makes room for it.
			if search.fitsBlocked() {
				take(n, gpu)
				return nil, true
			}
			if !s.Nominated[n.Name] {
				searches = append(searches, search)
			}
		}
	}

	var found []*search
	for _, search := range searches {
		for limit := 1; limit <= min(max(cfg.MaxMoves, 1), maxMoves) && search.best == nil; limit++ {
			search.makeRoom(search.free, limit, search.want(), search.keepBest)
		}
		if search.best != nil {
			found = append(found, search)
		}
	}
	if len(found) == 0 {
		return nil, false
	}
	slices.SortStableFunc(found, func(a, b *search) int { return a.cost.compare(b.cost) })

	best := found[0]
	plan = best.plan()
	plan.FreeBefore = best.node.largestFree()
	for _, m := range best.best {
		m.pod.place(m.to, needs(m.pod.request, m.to))
		moved[workload(m.pod.Pod)] = true
	}
	plan.FreeAfter = best.node.largestFree()
	take(best.node, best.free)
	for _, alternative := range found[1:] {
		plan.Alternatives = append(plan.Alternatives, *alternative.plan())
	}
	return plan, false
}

func (n *node) largestFree() int64 {
	var free int64
	for _, gpu := range n.gpus {
		if usable(gpu) {
			free = max(free, gpu.Devmem-gpu.UsedMem)
		}
	}
	return free
}

// workload identifies what recreates the Pod. Its cooldown starts with the
// first move, so a second move would have to wait for it.
func workload(p *corev1.Pod) types.UID {
	if owner := metav1.GetControllerOf(p); owner != nil {
		return owner.UID
	}
	return p.UID
}

type step struct {
	pod      *pod
	from, to *snapshot.GPU
	left     int64 // free memory on the target after the move
}

// cost ranks plans: fewest moves, lowest priority, least memory moved, then the
// tightest fit of each move.
type cost struct {
	moves    int
	priority int32
	mem      int64
	left     []int64
}

func (c cost) compare(o cost) int {
	return cmp.Or(cmp.Compare(c.moves, o.moves), cmp.Compare(c.priority, o.priority), cmp.Compare(c.mem, o.mem), slices.Compare(c.left, o.left))
}

// search looks for the cheapest moves that let the blocked Pod fit on one GPU.
type search struct {
	ctx     context.Context
	policy  string
	node    *node
	pods    []*pod // may move for the blocked Pod
	free    *snapshot.GPU
	blocked *corev1.Pod
	request device.ContainerDeviceRequest
	own     usage              // the blocked Pod's old share of free, HAMi drops it first
	moved   map[types.UID]bool // workloads

	steps []step
	best  []step
	cost  cost
}

// want is a Pod that needs room on a GPU. It holds own there already.
type want struct {
	pod     *corev1.Pod
	request device.ContainerDeviceRequest
	own     usage
}

func (s *search) want() want { return want{s.blocked, s.request, s.own} }

func (s *search) fitsBlocked() bool { return s.fitsWithout(s.free, s.want(), usage{}) }

// fitsWithout reports whether the Pod fits once the GPU gives back gone.
func (s *search) fitsWithout(gpu *snapshot.GPU, w want, gone usage) bool {
	left := *gpu
	release(&left, w.own)
	release(&left, gone)
	return fits(s.policy, w.pod, w.request, &left)
}

// most returns at least what moving limit Pods off the GPU can free.
func (s *search) most(gpu *snapshot.GPU, limit int) usage {
	var mem, cores []int64
	for _, p := range s.pods {
		if p.gpu == gpu && !s.moved[workload(p.Pod)] {
			mem, cores = append(mem, p.used.mem), append(cores, p.used.cores)
		}
	}
	limit = min(limit, len(mem))
	top := func(values []int64) (sum int64) {
		slices.Sort(values)
		for _, v := range values[len(values)-limit:] {
			sum += v
		}
		return sum
	}
	return usage{int64(limit), top(mem), top(cores)}
}

// makeRoom calls next with the moves left for every way to fit w on gpu by
// moving at most limit Pods, the first of them off gpu. A target that is too
// full is made room on first.
func (s *search) makeRoom(gpu *snapshot.GPU, limit int, w want, next func(limit int)) {
	if s.fitsWithout(gpu, w, usage{}) {
		next(limit)
		return
	}
	if s.ctx.Err() != nil || !s.fitsWithout(gpu, w, s.most(gpu, limit)) {
		return
	}
	for _, p := range s.pods {
		id := workload(p.Pod)
		if p.gpu != gpu || s.moved[id] {
			continue
		}
		s.moved[id] = true
		for _, to := range s.node.gpus {
			if to == gpu || to == s.free {
				continue
			}
			s.makeRoom(to, limit-1, want{pod: p.Pod, request: p.request}, func(limit int) {
				used := p.used
				p.place(to, needs(p.request, to))
				s.steps = append(s.steps, step{pod: p, from: gpu, to: to, left: to.Devmem - to.UsedMem})
				s.makeRoom(gpu, limit, w, next)
				p.place(gpu, used)
				s.steps = s.steps[:len(s.steps)-1]
			})
		}
		delete(s.moved, id)
	}
}

func (s *search) keepBest(int) {
	c := cost{moves: len(s.steps)}
	for i, step := range s.steps {
		if priority := corev1helpers.PodPriority(step.pod.Pod); i == 0 || priority > c.priority {
			c.priority = priority
		}
		c.mem += step.pod.Devices[0].Usedmem
		c.left = append(c.left, step.left)
	}
	if s.best == nil || c.compare(s.cost) < 0 {
		s.best, s.cost = slices.Clone(s.steps), c
	}
}

func (s *search) plan() *Plan {
	need := needs(s.request, s.free)
	plan := &Plan{Blocked: s.blocked, Node: s.node.Name, Frees: s.free.ID, Mem: need.mem, Cores: need.cores}
	for _, step := range s.best {
		plan.Moves = append(plan.Moves, Move{
			Pod: step.pod.Pod, From: step.from.ID, To: step.to.ID, Mem: step.pod.Devices[0].Usedmem,
		})
	}
	return plan
}
