package controller

import (
	"context"
	stderrors "errors"
	"fmt"
	"maps"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"

	placementv1 "gpu-descheduler/pkg/gpu-descheduler/api/v1"
	"gpu-descheduler/pkg/gpu-descheduler/cache"
	clusterstate "gpu-descheduler/pkg/gpu-descheduler/cluster_state"
	"gpu-descheduler/pkg/gpu-descheduler/defrag"
	"gpu-descheduler/pkg/gpu-descheduler/planner"
	"gpu-descheduler/pkg/gpu-descheduler/snapshot"
	"gpu-descheduler/pkg/gpu-descheduler/uuidkey"

	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/client-go/tools/events"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const (
	defaultSyncInterval = 1 * time.Minute
	// placementAnnotation holds the target GPUs and the node.
	placementAnnotation = "hami.placement.com/placement"
	reasonExpired       = "Expired"
)

// PlacementReconciler is responsible for watching HamiPodPlacement CRD and maintaining cache and status
type PlacementReconciler struct {
	client.Client
	// APIReader reads without the cache.
	APIReader    client.Reader
	Cache        *cache.PlacementCache
	ClusterState *clusterstate.ClusterState
	// ReadHAMi reads the settings of the running HAMi scheduler.
	ReadHAMi func(context.Context) (defrag.HAMi, error)
	Recorder events.EventRecorder
	// readyAt is when ReadyCheck passed, in Unix nanoseconds, 0 before that.
	readyAt atomic.Int64
}

var evictedPods = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "hami_descheduler_pods_evicted_total",
	Help: "Evictions for placements that the API server accepted (evicted) or refused, by who made the placement (manual, defrag).",
}, []string{"result", "trigger"})

func init() { metrics.Registry.MustRegister(evictedPods) }

// webhookDelay is how long the API server may take to send Pods to this process
// once it is ready.
const webhookDelay = 5 * time.Second

func (r *PlacementReconciler) Reconcile(ctx context.Context, req ctrl.Request) (result ctrl.Result, err error) {
	var pl placementv1.HamiPodPlacement
	defer func() {
		if left := timeLeft(&pl); err == nil && left > 0 && (result.RequeueAfter == 0 || left < result.RequeueAfter) {
			result.RequeueAfter = left
		}
	}()
	if err := r.Get(ctx, req.NamespacedName, &pl); err != nil {
		if errors.IsNotFound(err) {
			klog.V(3).InfoS("Placement deleted or not found, removing from cache",
				"namespace", req.Namespace,
				"name", req.Name)

			r.Cache.Delete(req.Namespace, req.Name)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	klog.V(4).InfoS("Reconciling placement",
		"namespace", pl.Namespace,
		"name", pl.Name,
		"reqID", pl.Spec.ReqID,
		"phase", pl.Status.Phase)

	pod, err := r.placedPod(ctx, &pl)
	if err != nil {
		return ctrl.Result{}, err
	}
	info, used := cache.GetReqIDConsumptionInfo(pl.Namespace, pl.Spec.ReqID)
	if pod == nil && used && info.Abandoned() {
		cache.UnmarkReqIDConsumed(pl.Namespace, pl.Spec.ReqID)
		used = false
	}
	switch {
	case !used:
	case info.PlacementName != pl.Name:
		return r.fail(ctx, &pl, fmt.Sprintf("Duplicate ReqID detected: %s is already used by placement %s/%s", pl.Spec.ReqID, info.PlacementNS, info.PlacementName))
	case info.PlacementUID != "" && info.PlacementUID != pl.UID:
		return r.fail(ctx, &pl, fmt.Sprintf("ReqID %s was already used by a deleted placement with this name", pl.Spec.ReqID))
	case pod == nil && !consumedInStatus(&pl) && info.Generation != 0 && info.Generation != pl.Generation:
		return r.fail(ctx, &pl, fmt.Sprintf(
			"Configuration modification rejected: ReqID %s was already consumed by Pod %s/%s at %v. "+
				"To apply new configuration, create a new HamiPodPlacement with a different ReqID.",
			pl.Spec.ReqID, info.PodNamespace, info.PodName, info.ConsumedAt.Format(time.RFC3339)))
	}
	if pod != nil {
		if err := r.track(ctx, &pl, pod); err != nil || pl.Status.Phase != "Matched" || pl.Spec.EvictPod == "" || pl.Status.EvictedAt != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil // nothing else looks for the end of the old Pod
	}

	// The in-memory record is gone after a restart or its TTL, but the status
	// still shows the consumption.
	if consumedInStatus(&pl) {
		cache.MarkReqIDConsumed(pl.Spec.ReqID, pl.Namespace, pl.Name, pl.Namespace, pl.Status.MatchedPodName, pl.Status.Phase)
		r.Cache.Delete(pl.Namespace, pl.Name)
		if pl.Status.Phase == "Matched" {
			return r.fail(ctx, &pl, fmt.Sprintf("Pod %s is gone and was not seen running on the target GPU", pl.Status.MatchedPodName))
		}
		return ctrl.Result{}, nil
	}

	if used && info.Phase == "Observing" {
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil // its Pod was just admitted
	}

	selector, err := metav1.LabelSelectorAsSelector(&pl.Spec.PodSelector)
	if err != nil {
		return r.fail(ctx, &pl, fmt.Sprintf("Invalid podSelector: %v", err))
	}
	if other, err := r.otherWithReqID(ctx, &pl); err != nil {
		return ctrl.Result{}, err
	} else if other != nil {
		return r.fail(ctx, &pl, fmt.Sprintf("Duplicate ReqID detected: %s is already used by placement %s/%s", pl.Spec.ReqID, other.Namespace, other.Name))
	}

	// A refused eviction is final, also when the Pod ends later.
	if pl.Status.Phase == "Failed" && (pl.Spec.EvictPod != "" || pl.Status.Reason == reasonExpired) {
		return ctrl.Result{}, nil
	}
	old, err := r.podToEvict(ctx, &pl)
	if err != nil {
		return ctrl.Result{}, err
	}
	if old == nil && pl.Status.Phase == "EvictingOldPod" {
		pl.Status.EvictedAt = ptr.To(metav1.Now())
	}
	if expired(&pl) && (old == nil || old.DeletionTimestamp == nil) {
		pl.Status.Reason = reasonExpired
		return r.fail(ctx, &pl, "No Pod used the placement in time")
	}

	if r.ClusterState == nil || !r.ClusterState.IsReady() || r.outdated(&pl) {
		klog.V(3).InfoS("Cluster state not ready, skipping validation")
		if cached, ok := r.Cache.Get(pl.Namespace, pl.Name); ok && (cached.UID != pl.UID || cached.Generation != pl.Generation) {
			r.Cache.Delete(pl.Namespace, pl.Name)
		}
		return ctrl.Result{RequeueAfter: time.Second}, nil
	}

	// Phase 1: evict the old Pod and wait until it is gone.
	if old != nil {
		return r.evict(ctx, &pl, old, selector)
	}

	// Phase 2: check the target node and GPUs
	nodeExists := r.ClusterState.NodeExists(pl.Spec.NodeName)
	allDevicesValid := true
	var unhealthy error
	var node corev1.Node
	if err := r.Get(ctx, client.ObjectKey{Name: pl.Spec.NodeName}, &node); client.IgnoreNotFound(err) != nil {
		return ctrl.Result{}, err
	}
	for _, deviceSpec := range pl.Spec.GPUDevices {
		deviceIndex, parseErr := parseDeviceSpecFromController(deviceSpec)
		if parseErr != nil {
			klog.ErrorS(parseErr, "Invalid GPU device spec format in placement", "node", pl.Spec.NodeName, "device", deviceSpec)
			allDevicesValid = false
			break
		}

		if !r.ClusterState.DeviceExistsByIndexOnNode(pl.Spec.NodeName, deviceIndex) {
			klog.ErrorS(nil, "Invalid GPU device in placement", "node", pl.Spec.NodeName, "deviceIndex", deviceIndex, "deviceSpec", deviceSpec)
			allDevicesValid = false
			break
		}
		if dev, ok := r.ClusterState.GetDeviceInfoByIndexOnNode(pl.Spec.NodeName, deviceIndex); ok && unhealthy == nil {
			unhealthy = snapshot.CheckHealth(&node, dev.ID)
		}
	}

	status := pl.Status.DeepCopy()
	if nodeExists && allDevicesValid && unhealthy == nil && len(pl.Spec.GPUDevices) > 0 {
		status.Phase = "Pending"
		status.Message = "Waiting for pod to be created"
	} else if !nodeExists {
		status.Phase = "Failed"
		status.Message = "Target node does not exist in scheduler cluster"
	} else if !allDevicesValid {
		status.Phase = "Failed"
		status.Message = "One or more GPU devices do not exist on target node or their index is not unique"
	} else if unhealthy != nil {
		status.Phase = "Failed"
		status.Message = "Target " + unhealthy.Error()
	} else {
		status.Phase = "Failed"
		status.Message = "No GPU devices specified"
	}

	if pl.Status.Phase != status.Phase || pl.Status.Message != status.Message {
		pl.Status = *status
		if err := r.Status().Update(ctx, &pl); err != nil {
			klog.ErrorS(err, "Failed to update placement status", "name", req.Name)
			return ctrl.Result{}, err
		}

		klog.V(2).InfoS("Updated placement status",
			"namespace", pl.Namespace,
			"name", pl.Name,
			"phase", status.Phase,
			"message", status.Message)
		if status.Phase == "Failed" {
			r.unreserve(ctx, &pl)
		}
	}
	// The cache offers a Failed placement to no Pod.
	r.Cache.AddOrUpdate(&pl)
	if status.Phase == "Failed" && pl.Spec.EvictPod == "" {
		return ctrl.Result{RequeueAfter: time.Minute}, nil // the node or GPU may come back
	}

	return ctrl.Result{}, nil
}

// outdated reports whether a target GPU is missing in metrics older than the
// placement, and asks HAMi for new ones. HAMi reports no GPUs for a node while
// its device plugin restarts.
func (r *PlacementReconciler) outdated(pl *placementv1.HamiPodPlacement) bool {
	if !r.ClusterState.GetLastSyncTime().Before(pl.CreationTimestamp.Time) {
		return false
	}
	missing := slices.ContainsFunc(pl.Spec.GPUDevices, func(spec string) bool {
		index, err := parseDeviceSpecFromController(spec)
		return err == nil && !r.ClusterState.DeviceExistsByIndexOnNode(pl.Spec.NodeName, index)
	})
	if missing {
		r.ClusterState.Refresh()
	}
	return missing
}

// fail marks the placement Failed.
func (r *PlacementReconciler) fail(ctx context.Context, pl *placementv1.HamiPodPlacement, message string) (ctrl.Result, error) {
	if pl.Status.Phase != "Failed" || pl.Status.Message != message {
		klog.InfoS("Placement failed", "placement", klog.KObj(pl), "reason", message)
		pl.Status.Phase = "Failed"
		pl.Status.Message = message
		if err := r.Status().Update(ctx, pl); err != nil {
			return ctrl.Result{}, err
		}
		r.unreserve(ctx, pl)
	}
	r.Cache.Delete(pl.Namespace, pl.Name)
	return ctrl.Result{}, nil
}

// placedPod returns the Pod that was created with the placement. It returns nil
// for a placement that is done.
func (r *PlacementReconciler) placedPod(ctx context.Context, pl *placementv1.HamiPodPlacement) (*corev1.Pod, error) {
	if pl.Status.Phase == "Completed" || (pl.Status.Phase == "Failed" && consumedInStatus(pl)) {
		return nil, nil
	}
	var pods corev1.PodList
	if err := r.List(ctx, &pods, client.InNamespace(pl.Namespace), client.UnsafeDisableDeepCopy); err != nil {
		return nil, err
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		// A copy of the Pod carries the reference too.
		if pl.Status.MatchedPodName != "" && pl.Status.MatchedPodName != pod.Name {
			continue
		}
		ref, tracked := pod.Annotations[cache.PlacementRefAnnotation]
		_, placed := pod.Annotations[placementAnnotation]
		// 0.0.3 wrote no reference, only the name into the status.
		if ref == cache.PlacementRef(pl) || (!tracked && placed && pl.Status.Phase == "Matched" && pl.Status.MatchedPodName != "") {
			return pod, nil
		}
	}
	return nil, nil
}

// track follows the Pod until it runs on the target GPUs.
func (r *PlacementReconciler) track(ctx context.Context, pl *placementv1.HamiPodPlacement, pod *corev1.Pod) error {
	old, err := r.podToEvict(ctx, pl)
	if err != nil {
		return err
	}
	// The replacement of a Deployment comes while the old Pod terminates.
	gone := old == nil && pl.Spec.EvictPod != "" && pl.Status.EvictedAt == nil
	if gone {
		pl.Status.EvictedAt = ptr.To(metav1.Now())
	}
	phase, reason, message := "Matched", "", fmt.Sprintf("Pod %s was created with this placement", pod.Name)
	if old != nil && old.DeletionTimestamp == nil {
		phase, message = "Failed", fmt.Sprintf("Pod %s used the placement before Pod %s was evicted", pod.Name, old.Name)
	} else if old == nil && expired(pl) && unschedulable(pod) {
		if err := r.unpin(ctx, pod); err != nil {
			return err
		}
		phase, reason, message = "Failed", reasonExpired, fmt.Sprintf("Pod %s could not be scheduled in time", pod.Name)
	} else if problem := misplaced(pl, pod); problem != "" {
		phase, message = "Failed", fmt.Sprintf("Pod %s %s", pod.Name, problem)
	} else if running(pod) {
		phase, message = "Completed", fmt.Sprintf("Pod %s is running on node %s", pod.Name, pod.Spec.NodeName)
	}
	// First, so that a failed write offers the placement to no other Pod.
	cache.MarkReqIDConsumed(pl.Spec.ReqID, pl.Namespace, pl.Name, pod.Namespace, pod.Name, phase)
	r.Cache.Delete(pl.Namespace, pl.Name)
	if gone || pl.Status.Phase != phase || pl.Status.MatchedPodName != pod.Name {
		pl.Status.Phase, pl.Status.Reason, pl.Status.Message, pl.Status.MatchedPodName = phase, reason, message, pod.Name
		if pl.Status.ConsumedAt == nil {
			pl.Status.ConsumedAt = ptr.To(metav1.Now())
		}
		if err := r.Status().Update(ctx, pl); err != nil {
			return err
		}
		klog.InfoS("Updated placement status", "placement", klog.KObj(pl), "phase", phase, "pod", klog.KObj(pod))
		if phase == "Failed" {
			r.unreserve(ctx, pl)
		}
	}
	return nil
}

// timeLeft returns how long the placement may still wait, 0 without a limit.
func timeLeft(pl *placementv1.HamiPodPlacement) time.Duration {
	if pl.Spec.TTLSeconds == 0 {
		return 0
	}
	start := pl.CreationTimestamp
	if pl.Status.EvictedAt != nil {
		start = *pl.Status.EvictedAt
	}
	return time.Until(start.Add(time.Duration(pl.Spec.TTLSeconds) * time.Second))
}

func expired(pl *placementv1.HamiPodPlacement) bool {
	return pl.Spec.TTLSeconds != 0 && timeLeft(pl) <= 0
}

func unschedulable(pod *corev1.Pod) bool {
	return pod.Spec.NodeName == "" && slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
		return c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse && c.Reason == corev1.PodReasonUnschedulable
	})
}

// unpin lets HAMi put the Pod on any GPU its user allows. It leaves a pin alone
// that is not the one from the webhook.
func (r *PlacementReconciler) unpin(ctx context.Context, pod *corev1.Pod) error {
	placed := pod.Annotations[placementAnnotation]
	pin := placed[:max(strings.LastIndex(placed, ","), 0)]
	original, pinned := pod.Annotations[cache.OriginalPinAnnotation]
	free := pod.DeepCopy()
	for key, value := range pod.Annotations {
		if pin == "" || value != pin || !strings.Contains(key, "/use-") {
			continue
		}
		if delete(free.Annotations, key); pinned {
			free.Annotations[key] = original
		}
	}
	if maps.Equal(free.Annotations, pod.Annotations) {
		return nil
	}
	klog.InfoS("Removing the GPU pin", "pod", klog.KObj(pod), "gpus", pin)
	// The Pod may be bound by now.
	return r.Patch(ctx, free, client.MergeFromWithOptions(pod, client.MergeFromWithOptimisticLock{}))
}

// misplaced says why the Pod does not complete the placement. It is empty while
// the Pod still can.
func misplaced(pl *placementv1.HamiPodPlacement, pod *corev1.Pod) string {
	switch {
	case pod.Status.Phase == corev1.PodFailed:
		return "failed before it was seen running"
	case pod.Spec.NodeName == "":
		return ""
	case pod.Spec.NodeName != pl.Spec.NodeName:
		return fmt.Sprintf("was scheduled on node %s instead of %s", pod.Spec.NodeName, pl.Spec.NodeName)
	}
	gpus, err := snapshot.GPUs(pod)
	if err != nil {
		return fmt.Sprintf("has an invalid GPU allocation: %v", err)
	}
	if _, nvidia := pod.Annotations[uuidkey.Build("NVIDIA", "")]; nvidia && len(gpus) == 0 {
		return "has no GPU from HAMi"
	}
	// Other vendors keep their allocations elsewhere, there only the node is checked.
	target := pod.Annotations[placementAnnotation]
	for _, gpu := range gpus {
		if !slices.Contains(strings.Split(target, ","), gpu) {
			return fmt.Sprintf("got %s, the target is %s", gpu, target)
		}
	}
	return ""
}

func running(pod *corev1.Pod) bool {
	return pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodRunning &&
		slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
			return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
		})
}

// ReadyCheck fails until this process is the leader and offers every placement
// that waits for a Pod, so the webhook gets no Pod it could not match. It gives
// up after a minute, because the HAMi scheduler may be down.
func (r *PlacementReconciler) ReadyCheck(elected <-chan struct{}, webhook healthz.Checker) healthz.Checker {
	electedAt := sync.OnceValue(time.Now)
	return func(req *http.Request) error {
		if r.readyAt.Load() != 0 {
			return nil
		}
		select {
		case <-elected:
		default:
			return stderrors.New("not the leader yet")
		}
		// Evictions start after this check, the replacements need the webhook.
		if err := webhook(req); err != nil {
			return err
		}
		if time.Since(electedAt()) < time.Minute {
			var all placementv1.HamiPodPlacementList
			if err := r.List(req.Context(), &all); err != nil {
				return err
			}
			for i := range all.Items {
				pl := &all.Items[i]
				_, offered := r.Cache.Get(pl.Namespace, pl.Name)
				if (pl.Status.Phase == "Pending" || pl.Status.Phase == "EvictingOldPod") && !offered && !cache.IsReqIDConsumed(pl.Namespace, pl.Spec.ReqID) {
					return fmt.Errorf("placement %s/%s is not offered yet", pl.Namespace, pl.Name)
				}
			}
		}
		r.readyAt.Store(time.Now().UnixNano())
		return nil
	}
}

// otherWithReqID returns an older placement of the namespace with the same ReqID, unless it
// failed before a Pod used it. A failed placement gives way to a newer one too.
func (r *PlacementReconciler) otherWithReqID(ctx context.Context, pl *placementv1.HamiPodPlacement) (*placementv1.HamiPodPlacement, error) {
	var all placementv1.HamiPodPlacementList
	if err := r.List(ctx, &all, client.InNamespace(pl.Namespace)); err != nil {
		return nil, err
	}
	for i := range all.Items {
		other := &all.Items[i]
		if other.Spec.ReqID != pl.Spec.ReqID || other.Name == pl.Name ||
			(other.Status.Phase == "Failed" && other.Status.ConsumedAt == nil) {
			continue
		}
		if pl.Status.Phase == "Failed" || other.CreationTimestamp.Before(&pl.CreationTimestamp) || (other.CreationTimestamp.Equal(&pl.CreationTimestamp) &&
			other.Name < pl.Name) {
			return other, nil
		}
	}
	return nil, nil
}

// podToEvict returns nil once the Pod is gone. A Pod younger than the placement
// is a replacement that reuses the name, for example of a StatefulSet.
func (r *PlacementReconciler) podToEvict(ctx context.Context, pl *placementv1.HamiPodPlacement) (*corev1.Pod, error) {
	if pl.Spec.EvictPod == "" {
		return nil, nil
	}
	var pod corev1.Pod
	err := r.Get(ctx, client.ObjectKey{Namespace: pl.Namespace, Name: pl.Spec.EvictPod}, &pod)
	if errors.IsNotFound(err) || (err == nil && pod.CreationTimestamp.After(pl.CreationTimestamp.Time)) {
		return nil, nil
	}
	return &pod, err
}

// checkTarget returns a refusal when the target cannot take the Pod, and an
// error when that cannot be told right now.
func (r *PlacementReconciler) checkTarget(ctx context.Context, pl *placementv1.HamiPodPlacement, pod *corev1.Pod, selector labels.Selector) (refusal, err error) {
	if len(pl.Spec.GPUDevices) == 0 {
		return fmt.Errorf("no GPU devices specified"), nil
	}
	var indexes []uint
	var node corev1.Node
	if err := r.Get(ctx, client.ObjectKey{Name: pl.Spec.NodeName}, &node); client.IgnoreNotFound(err) != nil {
		return nil, err
	}
	for _, spec := range pl.Spec.GPUDevices {
		index, err := parseDeviceSpecFromController(spec)
		if err != nil {
			return err, nil
		}
		if !r.ClusterState.DeviceExistsByIndexOnNode(pl.Spec.NodeName, index) {
			return fmt.Errorf("gpu-%d not found or not unique on node %s", index, pl.Spec.NodeName), nil
		}
		if dev, ok := r.ClusterState.GetDeviceInfoByIndexOnNode(pl.Spec.NodeName, index); ok {
			if err := snapshot.CheckHealth(&node, dev.ID); err != nil {
				return err, nil
			}
		}
		indexes = append(indexes, index)
	}
	hami, err := r.ReadHAMi(ctx)
	if errors.IsNotFound(err) {
		// HAMi was not installed with its chart, so its defaults are the best guess.
		hami.Device = snapshot.DefaultConfig()
	} else if err != nil {
		return nil, err
	}
	s, err := snapshot.Build(ctx, r.Client, hami.Device)
	if err != nil {
		return nil, err
	}
	if n := s.Nodes[pl.Spec.NodeName]; n != nil {
		if !labels.SelectorFromSet(hami.NodeSelector).Matches(labels.Set(n.Labels)) {
			return fmt.Errorf("HAMi does not schedule on node %s", n.Name), nil
		}
		for _, gpu := range n.GPUs {
			if slices.Contains(indexes, gpu.Index) && !gpu.Health {
				return fmt.Errorf("gpu-%d on node %s is unhealthy", gpu.Index, n.Name), nil
			}
		}
	}
	// A placement can also evict a Pod to make room for another workload, whose
	// needs are not known yet.
	if selector.Matches(labels.Set(pod.Labels)) {
		if name := pod.Spec.SchedulerName; name != "" && name != cache.SchedulerName {
			return fmt.Errorf("it uses the scheduler %s, placements work with %s only", name, cache.SchedulerName), nil
		}
		err := planner.CheckTarget(hami.GPUPolicy, s, pod, pl.Spec.NodeName, indexes)
		if stderrors.Is(err, planner.ErrNotModelled) {
			err = r.ClusterState.CheckMoveCapacity(pl.Namespace, pod.Name, pl.Spec.NodeName, indexes)
		}
		if err != nil || !hami.Reservations {
			return err, nil
		}
		return r.reserveTarget(ctx, pl, pod, s, indexes)
	}
	return r.ClusterState.CheckMoveCapacity(pl.Namespace, pod.Name, pl.Spec.NodeName, indexes), nil
}

// reserveTarget holds the target GPUs in HAMi for the replacement, so that no
// other Pod takes them after the eviction. HAMi cannot do that for MIG and MPS, and
// with more targets than GPUs in use it is open which ones the Pod gets.
func (r *PlacementReconciler) reserveTarget(ctx context.Context, pl *placementv1.HamiPodPlacement, pod *corev1.Pod, s *snapshot.Snapshot, indexes []uint) (refusal, err error) {
	i := slices.IndexFunc(s.Allocated, func(p snapshot.AllocatedPod) bool { return p.UID == pod.UID })
	n := s.Nodes[pl.Spec.NodeName]
	if i < 0 || n == nil {
		return nil, nil
	}
	var mem, cores int64
	for _, d := range s.Allocated[i].Devices {
		mem, cores = max(mem, int64(d.Usedmem)), max(cores, int64(d.Usedcores))
	}
	replacement := &metav1.LabelSelector{MatchLabels: map[string]string{cache.PlacementUIDLabel: string(pl.UID)}}
	spec := defrag.ReservationSpec{NodeName: n.Name, PodSelector: replacement, TakesOver: []types.UID{pod.UID}, TTLSeconds: 2 * pl.Spec.TTLSeconds}
	if spec.TTLSeconds == 0 {
		spec.TTLSeconds = math.MaxInt64 // as long as HAMi allows
	}
	for _, gpu := range n.GPUs {
		if !slices.Contains(indexes, gpu.Index) {
			continue
		}
		if gpu.Mode == "mig" || gpu.Mode == "mps" {
			return nil, nil
		}
		spec.Devices = append(spec.Devices, defrag.ReservedDevice{UUID: gpu.ID, MemoryMiB: mem, Cores: cores})
	}
	if len(spec.Devices) == 0 || len(spec.Devices) != len(s.Allocated[i].Devices) {
		return nil, nil
	}
	u := reservation(pl)
	u.SetOwnerReferences([]metav1.OwnerReference{*metav1.NewControllerRef(pl, placementv1.GroupVersion.WithKind("HamiPodPlacement"))})
	u.SetLabels(map[string]string{"app.kubernetes.io/managed-by": "gpu-descheduler"})
	return defrag.Reserve(ctx, r.Client, u, spec)
}

func reservation(pl *placementv1.HamiPodPlacement) *unstructured.Unstructured {
	return defrag.Reservation(pl.Namespace, "placement-"+string(pl.UID))
}

// unreserve gives the target back after a failure. Otherwise HAMi does it once
// the replacement runs, or after the time limit.
func (r *PlacementReconciler) unreserve(ctx context.Context, pl *placementv1.HamiPodPlacement) {
	if pl.Spec.EvictPod == "" {
		return
	}
	// Without the CRD there is no such kind.
	if err := r.Delete(ctx, reservation(pl)); client.IgnoreNotFound(err) != nil && !meta.IsNoMatchError(err) {
		klog.ErrorS(err, "Cannot delete the GPU reservation", "placement", klog.KObj(pl))
	}
}

// evict evicts the Pod unless it is already terminating. A restart between the
// status update and the eviction repeats the eviction.
func (r *PlacementReconciler) evict(ctx context.Context, pl *placementv1.HamiPodPlacement, pod *corev1.Pod, selector labels.Selector) (ctrl.Result, error) {
	// Evicting is irreversible, so refuse it when the target cannot take the Pod.
	if pod.DeletionTimestamp == nil {
		refusal, err := r.checkTarget(ctx, pl, pod, selector)
		if refusal != nil {
			return r.fail(ctx, pl, fmt.Sprintf("Not evicting pod %s: %v", pod.Name, refusal))
		}
		if err != nil {
			if message := fmt.Sprintf("Waiting to evict pod %s: %v", pod.Name, err); pl.Status.Message != message {
				pl.Status.Message = message
				if updateErr := r.Status().Update(ctx, pl); updateErr != nil {
					return ctrl.Result{}, updateErr
				}
			}
			klog.ErrorS(err, "Cannot check the eviction target yet", "placement", klog.KObj(pl))
			return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
		}
	}
	if pl.Status.Phase != "EvictingOldPod" {
		pl.Status.Phase = "EvictingOldPod"
		pl.Status.Message = fmt.Sprintf("Evicting old pod %s to allow migration", pod.Name)
		if err := r.Status().Update(ctx, pl); err != nil {
			return ctrl.Result{}, err
		}
	}
	// The replacement can arrive as soon as the Pod terminates.
	r.Cache.AddOrUpdate(pl)
	if readyAt := r.readyAt.Load(); pod.DeletionTimestamp == nil && (readyAt == 0 || time.Since(time.Unix(0, readyAt)) < webhookDelay) {
		return ctrl.Result{RequeueAfter: time.Second}, nil // it would miss the webhook
	}
	if pod.DeletionTimestamp == nil {
		// The status update above starts another run, whose cache may not show the eviction yet.
		var live corev1.Pod
		if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(pod), &live); client.IgnoreNotFound(err) != nil {
			return ctrl.Result{}, err
		}
		if live.UID != pod.UID || live.DeletionTimestamp != nil {
			return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
		}
		// The Pod keeps its own grace period.
		eviction := &policyv1.Eviction{
			ObjectMeta:    metav1.ObjectMeta{Name: pod.Name, Namespace: pod.Namespace},
			DeleteOptions: &metav1.DeleteOptions{Preconditions: metav1.NewUIDPreconditions(string(pod.UID))},
		}
		err := r.SubResource("eviction").Create(ctx, pod, eviction)
		trigger := "manual"
		if pl.Labels[defrag.PlanLabel] != "" {
			trigger = "defrag"
		}
		var answer errors.APIStatus
		switch {
		case err == nil, errors.IsNotFound(err), errors.IsConflict(err):
		case !stderrors.As(err, &answer), errors.IsTimeout(err), errors.IsServerTimeout(err), errors.IsServiceUnavailable(err), errors.IsUnexpectedServerError(err):
			return ctrl.Result{}, err // the eviction may have happened
		default:
			evictedPods.WithLabelValues("refused", trigger).Inc()
			return r.fail(ctx, pl, fmt.Sprintf("Failed to evict old pod %s: %v", pod.Name, err))
		}
		if err == nil {
			evictedPods.WithLabelValues("evicted", trigger).Inc()
			r.Recorder.Eventf(pod, pl, corev1.EventTypeNormal, "Descheduled", "Evicting", "Evicted for HamiPodPlacement %s, its target is %s on node %s",
				pl.Name, strings.Join(pl.Spec.GPUDevices, ", "), pl.Spec.NodeName)
		}
		klog.InfoS("Evicted the old Pod", "pod", klog.KObj(pod), "uid", pod.UID, "placement", klog.KObj(pl))
	}
	return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
}

// parseDeviceSpecFromController parses device spec in format "gpu-0/70"
// Returns: deviceIndex (device index), error
// Example: "gpu-0/70" -> (deviceIndex=0, err=nil)
func parseDeviceSpecFromController(deviceSpec string) (uint, error) {
	parts := strings.Split(deviceSpec, "/")
	if len(parts) < 1 || len(parts) > 2 {
		return 0, fmt.Errorf("invalid device spec format: %s, expected format: gpu-<index>[/<core%%>]", deviceSpec)
	}

	indexPart := strings.TrimSpace(parts[0])
	if !strings.HasPrefix(indexPart, "gpu-") {
		return 0, fmt.Errorf("invalid device index format: %s, expected prefix: gpu-", indexPart)
	}

	indexStr := strings.TrimPrefix(indexPart, "gpu-")
	rawIndex, parseErr := strconv.Atoi(indexStr)
	if parseErr != nil {
		return 0, fmt.Errorf("invalid device index number in %s: %v", indexStr, parseErr)
	}

	return uint(rawIndex), nil
}

func (r *PlacementReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&placementv1.HamiPodPlacement{}).
		Watches(
			&corev1.Pod{},
			handler.EnqueueRequestsFromMapFunc(r.findPlacementsForPod),
		).
		Complete(r)
}

// findPlacementsForPod returns the placement the Pod was created with.
func (r *PlacementReconciler) findPlacementsForPod(_ context.Context, pod client.Object) []reconcile.Request {
	name, _, ok := strings.Cut(pod.GetAnnotations()[cache.PlacementRefAnnotation], "/")
	if !ok {
		return nil
	}
	return []reconcile.Request{{NamespacedName: client.ObjectKey{Namespace: pod.GetNamespace(), Name: name}}}
}

// StartClusterStateSync starts the cluster state sync goroutine, should be called before manager.Start()
func StartClusterStateSync(schedulerURL string, syncInterval time.Duration, rediscoverFn clusterstate.RediscoverFunc) *clusterstate.ClusterState {
	if syncInterval <= 0 {
		syncInterval = defaultSyncInterval
	}

	cs := clusterstate.NewClusterState(schedulerURL, rediscoverFn)
	//cs := clusterstate.NewFakeClusterState()
	go cs.StartSync(syncInterval)

	klog.InfoS("Cluster state sync started",
		"schedulerURL", schedulerURL,
		"syncInterval", syncInterval,
		"autoRediscover", rediscoverFn != nil)

	printClusterStateInfo(cs)

	return cs
}

// printClusterStateInfo prints cluster state information (for debugging)
func printClusterStateInfo(cs *clusterstate.ClusterState) {
	klog.InfoS("========== Cluster State Information ==========")
	klog.InfoS("Total nodes in cluster:", "count", len(cs.GetAllNodes()))

	for nodeName, nodeInfo := range cs.GetAllNodes() {
		klog.InfoS("--- Node Details ---",
			"nodeName", nodeName,
			"healthy", nodeInfo.Healthy,
			"gpuCount", len(nodeInfo.DevicesByIndex))

		for deviceIndex, deviceInfo := range nodeInfo.DevicesByIndex {
			klog.InfoS("GPU Device",
				"nodeName", nodeName,
				"deviceIndex", deviceIndex,
				"deviceType", deviceInfo.Type,
				"deviceVendor", deviceInfo.DeviceVendor,
				"devmem(MB)", deviceInfo.Devmem,
				"devcore", deviceInfo.Devcore,
				"health", deviceInfo.Health,
				"mode", deviceInfo.Mode,
				"numa", deviceInfo.Numa)
		}
	}

	klog.InfoS("========== End of Cluster State Information ==========")
}

// consumedInStatus reports whether the placement's status shows that a Pod
// already used it.
func consumedInStatus(pl *placementv1.HamiPodPlacement) bool {
	switch pl.Status.Phase {
	case "Matched", "Completed", "PartiallyCompleted":
		return true
	}
	return pl.Status.ConsumedAt != nil
}
