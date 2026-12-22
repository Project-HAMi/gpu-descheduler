package defrag

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"math"
	"net/http"
	"slices"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/events"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	placementv1 "gpu-descheduler/pkg/gpu-descheduler/api/v1"
	"gpu-descheduler/pkg/gpu-descheduler/cache"
	"gpu-descheduler/pkg/gpu-descheduler/eligibility"
	"gpu-descheduler/pkg/gpu-descheduler/planner"
	"gpu-descheduler/pkg/gpu-descheduler/snapshot"
)

const (
	// runTimeout ends a run that waits for a missing permission or searches too long.
	runTimeout = time.Minute
	// placementAnnotation marks a Pod that a placement moved.
	placementAnnotation = "hami.placement.com/placement"

	resultPlanned   = "planned"
	resultUnplanned = "unplanned"
	resultError     = "error"
)

var (
	blockedPods = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "hami_descheduler_defrag_blocked_pods",
		Help: "Pods that waited longer than minPending in the last run, with or without a plan. NaN without a successful run.",
	})
	plansTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "hami_descheduler_defrag_plans_total",
		Help: "New or changed plans (planned), Pods that newly have none (unplanned) and failed runs (error).",
	}, []string{"result"})
)

func init() {
	metrics.Registry.MustRegister(blockedPods, plansTotal)
	blockedPods.Set(math.NaN())
	for _, result := range []string{resultPlanned, resultUnplanned, resultError} {
		plansTotal.WithLabelValues(result)
	}
}

// Report is the result of the last run, served on /api/v1/defrag/plans.
type Report struct {
	LastRun   *time.Time `json:"lastRun,omitempty"` // unset before the first run and when not leading
	Error     string     `json:"error,omitempty"`
	Plans     []Plan     `json:"plans"`
	Unplanned []string   `json:"unplanned"` // blocked Pods without a plan
}

// Plan is one plan. GPUs are named by index.
type Plan struct {
	ID             string        `json:"id"`
	Blocked        string        `json:"blocked"`
	Node           string        `json:"node"`
	Frees          string        `json:"frees"`
	LargestFreeMiB BeforeAfter   `json:"largestFreeMiB"` // on the node
	Moves          []Move        `json:"moves"`
	Alternatives   []Alternative `json:"alternatives"`
}

type BeforeAfter struct {
	Before int64 `json:"before"`
	After  int64 `json:"after"`
}

type Move struct {
	Pod    string `json:"pod"`
	Node   string `json:"node"`
	From   string `json:"from"`
	To     string `json:"to"`
	MemMiB int64  `json:"memMiB"`
}

// Alternative sums up a plan that was not chosen.
type Alternative struct {
	Node   string `json:"node"`
	Frees  string `json:"frees"`
	Moves  int    `json:"moves"`
	MemMiB int64  `json:"memMiB"`
}

// Runner plans every interval. The manager starts it on the leader only.
type Runner struct {
	Config     Config
	Client     client.Client // the manager's, it reads from informers
	KubeClient kubernetes.Interface
	Recorder   events.EventRecorder
	// SchedulerNamespace and SchedulerService name HAMi's scheduler Service.
	SchedulerNamespace, SchedulerService string

	report atomic.Pointer[Report]
	// reported is the plan ID last reported per blocked Pod, empty without a plan.
	reported map[types.UID]string
	// gated is when a Pending Pod last had a scheduling gate in a run.
	gated map[types.UID]time.Time
}

// Start runs until ctx ends.
func (r *Runner) Start(ctx context.Context) error {
	wait.UntilWithContext(ctx, r.run, r.Config.Interval.Duration)
	return nil
}

func (r *Runner) run(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, runTimeout)
	defer cancel()
	now := time.Now()
	report := &Report{LastRun: &now, Plans: []Plan{}, Unplanned: []string{}}
	if err := r.plan(ctx, report, now); errors.Is(err, errMoving) {
		return
	} else if err != nil {
		klog.ErrorS(err, "Auto-defrag run failed")
		plansTotal.WithLabelValues(resultError).Inc()
		blockedPods.Set(math.NaN())
		report.Error = err.Error()
	}
	r.report.Store(report)
}

func (r *Runner) plan(ctx context.Context, report *Report, now time.Time) error {
	history, err := r.history(ctx, now)
	if err != nil {
		return err
	}
	hami, err := ReadHAMi(ctx, r.KubeClient, r.SchedulerNamespace, r.SchedulerService)
	if err != nil {
		return err
	}
	if hami.SchedulerName != cache.SchedulerName {
		return fmt.Errorf("HAMi's scheduler is named %s, placements work with %s only", hami.SchedulerName, cache.SchedulerName)
	}
	if r.Config.Mode == ModeExecute && hami.Reservations {
		if err := r.dropReservations(ctx, history); err != nil {
			return err
		}
	}
	s, err := snapshot.Build(ctx, r.Client, hami.Device)
	if err != nil {
		return err
	}
	// HAMi schedules on these nodes only.
	nodes := labels.SelectorFromSet(hami.NodeSelector)
	maps.DeleteFunc(s.Nodes, func(_ string, n *snapshot.Node) bool { return !nodes.Matches(labels.Set(n.Labels)) })

	eligible, err := r.eligible(ctx, s, history.stopped, now)
	if err != nil {
		return err
	}
	gated := map[types.UID]time.Time{}
	for _, p := range s.Pending {
		if len(p.Spec.SchedulingGates) > 0 {
			gated[p.UID] = now
		} else if last, ok := r.gated[p.UID]; ok {
			gated[p.UID] = last
		}
	}
	r.gated = gated
	plans, unplanned, err := planner.Find(ctx, planner.Config{
		Gated:      gated,
		MinPending: r.Config.MinPending.Duration, MaxMoves: r.Config.MaxMovesPerPlan,
		SchedulerName: hami.SchedulerName, GPUPolicy: hami.GPUPolicy,
	}, s, eligible, now)

	reported := map[types.UID]string{}
	for i := range plans {
		plan := newPlan(s, &plans[i])
		report.Plans = append(report.Plans, plan)
		blocked := plans[i].Blocked
		reported[blocked.UID] = plan.ID
		if r.reported[blocked.UID] != plan.ID {
			plansTotal.WithLabelValues(resultPlanned).Inc()
			klog.InfoS("Auto-defrag found a plan", "mode", r.Config.Mode, "plan", plan)
			note := "Moving other Pods would make room on a GPU of node %s, see /api/v1/defrag/plans. Nothing is moved in dry run."
			if r.Config.Mode == ModeExecute {
				note = "Moving other Pods makes room on a GPU of node %s, see /api/v1/defrag/plans."
			}
			// Repeated events keep their first text, so it has no details that can change.
			r.Recorder.Eventf(blocked, s.Nodes[plan.Node].Node, corev1.EventTypeNormal, "DefragPlanned", r.Config.Mode, note, plan.Node)
		}
	}
	for _, pod := range unplanned {
		report.Unplanned = append(report.Unplanned, pod.Namespace+"/"+pod.Name)
		why := history.stopped[pod.UID]
		reported[pod.UID] = why
		if id, ok := r.reported[pod.UID]; !ok || id != why {
			plansTotal.WithLabelValues(resultUnplanned).Inc()
			if why != "" {
				klog.InfoS("Auto-defrag moves no more Pods for a Pod", "pod", klog.KObj(pod), "reason", why)
				r.Recorder.Eventf(pod, nil, corev1.EventTypeWarning, "DefragAborted", r.Config.Mode, "No more Pods are moved for now: %s", why)
			}
		}
	}
	if err != nil {
		// The Pods that were not reached keep what was reported before.
		for uid, id := range r.reported {
			if _, ok := reported[uid]; !ok {
				reported[uid] = id
			}
		}
	}
	r.reported = reported
	if err != nil {
		return fmt.Errorf("search for plans: %w", err)
	}
	blockedPods.Set(float64(len(plans) + len(unplanned)))
	if r.Config.Mode != ModeExecute {
		return nil
	}
	return r.move(ctx, s, plans, report.Plans, history, hami.Reservations)
}

// eligible collects what eligibility.Check needs to know about a Pod.
func (r *Runner) eligible(ctx context.Context, s *snapshot.Snapshot, stopped map[types.UID]string, now time.Time) (planner.Eligible, error) {
	var namespaces corev1.NamespaceList
	var budgets policyv1.PodDisruptionBudgetList
	var placements placementv1.HamiPodPlacementList
	for _, list := range []client.ObjectList{&namespaces, &budgets, &placements} {
		if err := r.Client.List(ctx, list); err != nil {
			return nil, fmt.Errorf("list %T: %w", list, err)
		}
	}
	namespaceLabels := map[string]map[string]string{}
	for _, ns := range namespaces.Items {
		namespaceLabels[ns.Name] = ns.Labels
	}
	pdbs := map[string][]policyv1.PodDisruptionBudget{}
	for _, pdb := range budgets.Items {
		pdbs[pdb.Namespace] = append(pdbs[pdb.Namespace], pdb)
	}
	// A replacement that is still there tells when its workload moved, also after
	// the placement is gone.
	lastMove := map[types.UID]time.Time{}
	note := func(pod *corev1.Pod) {
		owner := metav1.GetControllerOf(pod)
		if _, placed := pod.Annotations[placementAnnotation]; placed && owner != nil && pod.CreationTimestamp.After(lastMove[owner.UID]) {
			lastMove[owner.UID] = pod.CreationTimestamp.Time
		}
	}
	for _, pods := range s.Pods {
		for _, pod := range pods {
			note(pod)
		}
	}
	for _, p := range s.Pending {
		note(p.Pod)
	}

	// A StatefulSet can wait for a lower ordinal before it replaces a Pod.
	firstNotReady := map[types.UID]string{}
	notReady := func(pod *corev1.Pod) {
		owner := metav1.GetControllerOf(pod)
		if owner == nil || owner.Kind != "StatefulSet" || slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
			return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
		}) {
			return
		}
		if first, ok := firstNotReady[owner.UID]; !ok || lowerOrdinal(pod.Name, first) {
			firstNotReady[owner.UID] = pod.Name
		}
	}
	for _, pods := range s.Pods {
		for _, pod := range pods {
			notReady(pod)
		}
	}
	for _, p := range s.Pending {
		notReady(p.Pod)
	}

	candidates := map[types.UID]eligibility.Candidate{}
	replaced := map[types.UID]bool{}
	return func(p *snapshot.AllocatedPod, blocked *corev1.Pod) bool {
		if stopped[blocked.UID] != "" {
			return false
		}
		c, ok := candidates[p.UID]
		if !ok {
			c = eligibility.Candidate{Pod: p.Pod, NamespaceLabels: namespaceLabels[p.Namespace], PDBs: pdbs[p.Namespace]}
			if owner := metav1.GetControllerOf(p); owner != nil {
				c.LastMove = lastMove[owner.UID]
				first, ok := firstNotReady[owner.UID]
				c.WaitsForSibling = ok && lowerOrdinal(first, p.Name)
			}
			for _, d := range p.Devices {
				c.Devices = append(c.Devices, eligibility.Device{UUID: d.UUID, Mode: s.Nodes[p.Node].GPUs[d.UUID].Mode})
			}
			for i := range placements.Items {
				addPlacement(&c, &placements.Items[i])
			}
			candidates[p.UID] = c
		}
		if eligibility.Check(r.Config.eligibility, c, blocked, now) != eligibility.None {
			return false
		}
		if _, ok := replaced[p.UID]; !ok {
			replaced[p.UID] = r.isReplaced(ctx, p.Pod)
		}
		return replaced[p.UID]
	}, nil
}

// isReplaced reports whether the Pod's controller starts the same Pod again. A
// ReplicaSet always does.
func (r *Runner) isReplaced(ctx context.Context, pod *corev1.Pod) bool {
	if metav1.GetControllerOf(pod).Kind == "ReplicaSet" {
		return true
	}
	_, err := replacementSelector(ctx, r.KubeClient, pod)
	if err != nil {
		klog.V(2).InfoS("Auto-defrag leaves the Pod where it is", "pod", klog.KObj(pod), "reason", err.Error())
	}
	return err == nil
}

// lowerOrdinal compares two Pod names of one StatefulSet.
func lowerOrdinal(a, b string) bool {
	return cmp.Or(cmp.Compare(len(a), len(b)), cmp.Compare(a, b)) < 0
}

// addPlacement notes a placement of the Pod or its workload. A placement names
// the workload by its Pod selector, one from NewPlacement by a label too. A Pod newer than the placement is not
// the one it evicts, it only has the same name.
func addPlacement(c *eligibility.Candidate, placement *placementv1.HamiPodPlacement) {
	if placement.Namespace != c.Pod.Namespace {
		return
	}
	selector, err := metav1.LabelSelectorAsSelector(&placement.Spec.PodSelector)
	owner := metav1.GetControllerOf(c.Pod)
	sibling := owner != nil && placement.Labels[ownerLabel] == string(owner.UID)
	evicts := placement.Spec.EvictPod == c.Pod.Name && !c.Pod.CreationTimestamp.After(placement.CreationTimestamp.Time)
	if !evicts && !sibling && (err != nil || !selector.Matches(labels.Set(c.Pod.Labels))) {
		return
	}
	switch placement.Status.Phase {
	case "Completed", "PartiallyCompleted", "Failed":
	default:
		c.InPlacement = true
	}
	for _, at := range []*metav1.Time{placement.Status.EvictedAt, placement.Status.ConsumedAt} {
		if at != nil && at.After(c.LastMove) {
			c.LastMove = at.Time
		}
	}
}

func newPlan(s *snapshot.Snapshot, p *planner.Plan) Plan {
	gpu := func(node, uuid string) string { return fmt.Sprintf("gpu-%d", s.Nodes[node].GPUs[uuid].Index) }
	hash := fnv.New32a()
	_, _ = fmt.Fprint(hash, p.Blocked.UID, p.Frees)
	plan := Plan{
		Blocked: p.Blocked.Namespace + "/" + p.Blocked.Name, Node: p.Node, Frees: gpu(p.Node, p.Frees),
		LargestFreeMiB: BeforeAfter{p.FreeBefore, p.FreeAfter}, Alternatives: []Alternative{},
	}
	for _, m := range p.Moves {
		_, _ = fmt.Fprint(hash, m.Pod.UID, m.From, m.To)
		plan.Moves = append(plan.Moves, Move{
			Pod: m.Pod.Namespace + "/" + m.Pod.Name, Node: p.Node, From: gpu(p.Node, m.From), To: gpu(p.Node, m.To), MemMiB: m.Mem,
		})
	}
	plan.ID = fmt.Sprintf("%.54s-%08x", p.Node, hash.Sum32()) // fits into a label
	for _, a := range p.Alternatives {
		alternative := Alternative{Node: a.Node, Frees: gpu(a.Node, a.Frees), Moves: len(a.Moves)}
		for _, m := range a.Moves {
			alternative.MemMiB += m.Mem
		}
		plan.Alternatives = append(plan.Alternatives, alternative)
	}
	return plan
}

// ServeHTTP returns the last report.
func (r *Runner) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	report := r.report.Load()
	if report == nil {
		report = &Report{Plans: []Plan{}, Unplanned: []string{}}
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(report); err != nil {
		klog.ErrorS(err, "Failed to write the defrag plans")
	}
}
