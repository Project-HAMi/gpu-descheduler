package controller

import (
	"context"
	stderrors "errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	placementv1 "gpu-descheduler/pkg/gpu-descheduler/api/v1"
	"gpu-descheduler/pkg/gpu-descheduler/cache"
	clusterstate "gpu-descheduler/pkg/gpu-descheduler/cluster_state"
	"gpu-descheduler/pkg/gpu-descheduler/defrag"
	"gpu-descheduler/pkg/gpu-descheduler/planner"
	"gpu-descheduler/pkg/gpu-descheduler/snapshot"

	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const defaultSyncInterval = 1 * time.Minute

// PlacementReconciler is responsible for watching HamiPodPlacement CRD and maintaining cache and status
type PlacementReconciler struct {
	client.Client
	Cache        *cache.PlacementCache
	ClusterState *clusterstate.ClusterState
	// ReadHAMi reads the settings of the running HAMi scheduler.
	ReadHAMi func(context.Context) (defrag.HAMi, error)
}

func (r *PlacementReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var pl placementv1.HamiPodPlacement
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

	if cache.IsReqIDConsumed(pl.Spec.ReqID) {
		consumedInfo, _ := cache.GetReqIDConsumptionInfo(pl.Spec.ReqID)

		if consumedInfo.PlacementUID != "" && consumedInfo.PlacementUID != pl.UID && consumedInfo.PlacementNS == pl.Namespace && consumedInfo.PlacementName == pl.Name {
			return r.fail(ctx, &pl, fmt.Sprintf("ReqID %s was already used by a deleted placement with this name", pl.Spec.ReqID))
		}
		if consumedInfo.PlacementNS == pl.Namespace && consumedInfo.PlacementName == pl.Name {
			klog.V(3).InfoS("Placement with consumed ReqID is being reconciled, checking for configuration drift",
				"reqID", pl.Spec.ReqID,
				"currentPhase", pl.Status.Phase,
				"consumedPhase", consumedInfo.Phase)

			// The webhook drops a placement from the cache when it is consumed,
			// so compare the generation recorded at that point instead.
			if consumedInfo.Generation != 0 && pl.Generation != consumedInfo.Generation && pl.Status.Phase != "Failed" {
				klog.ErrorS(nil, "Configuration drift detected! Attempting to modify already-consumed placement",
					"reqID", pl.Spec.ReqID,
					"placement", pl.Namespace+"/"+pl.Name,
					"consumedBy", consumedInfo.PodNamespace+"/"+consumedInfo.PodName,
					"action", "Rejecting modification and marking as Failed")

				pl.Status.Phase = "Failed"
				pl.Status.Message = fmt.Sprintf(
					"Configuration modification rejected: ReqID %s was already consumed by Pod %s/%s at %v. "+
						"To apply new configuration, create a new HamiPodPlacement with a different ReqID.",
					pl.Spec.ReqID,
					consumedInfo.PodNamespace,
					consumedInfo.PodName,
					consumedInfo.ConsumedAt.Format(time.RFC3339),
				)

				if err := r.Status().Update(ctx, &pl); err != nil {
					klog.ErrorS(err, "Failed to update placement status after config drift detection",
						"name", req.Name)
					return ctrl.Result{}, err
				}

				cache.MarkReqIDConsumed(
					pl.Spec.ReqID,
					pl.Namespace,
					pl.Name,
					consumedInfo.PodNamespace,
					consumedInfo.PodName,
					"Failed",
				)

				return ctrl.Result{}, nil
			}

			if consumedInfo.Phase == "Observing" {
				if pl.Status.Phase == "Failed" || pl.Status.Phase == "Completed" {
					klog.InfoS("Placement reached terminal state while observing, updating consumed phase",
						"reqID", pl.Spec.ReqID,
						"placementPhase", pl.Status.Phase,
						"previousConsumedPhase", consumedInfo.Phase)

					cache.MarkReqIDConsumed(
						pl.Spec.ReqID,
						pl.Namespace,
						pl.Name,
						consumedInfo.PodNamespace,
						consumedInfo.PodName,
						pl.Status.Phase,
					)

					klog.V(4).InfoS("Placement in terminal state, stopping observation",
						"reqID", pl.Spec.ReqID,
						"phase", pl.Status.Phase)
					return ctrl.Result{}, nil
				}

				klog.V(4).InfoS("Placement is being observed, skipping validation",
					"reqID", pl.Spec.ReqID)
				// Record the consumption in the API, so a restart cannot
				// offer the placement to another Pod.
				if pl.Status.ConsumedAt == nil {
					consumedAt := metav1.NewTime(consumedInfo.ConsumedAt)
					pl.Status.ConsumedAt = &consumedAt
					if err := r.Status().Update(ctx, &pl); err != nil {
						return ctrl.Result{}, err
					}
				}
				return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
			}

			klog.V(4).InfoS("Placement in terminal state, no further action needed",
				"reqID", pl.Spec.ReqID,
				"phase", consumedInfo.Phase)
			return ctrl.Result{}, nil
		} else {
			klog.V(2).InfoS("ReqID consumed by different placement, this might be a duplicate ReqID error",
				"currentPlacement", pl.Namespace+"/"+pl.Name,
				"originalPlacement", consumedInfo.PlacementNS+"/"+consumedInfo.PlacementName,
				"reqID", pl.Spec.ReqID)

			pl.Status.Phase = "Failed"
			pl.Status.Message = fmt.Sprintf(
				"Duplicate ReqID detected: %s is already used by placement %s/%s",
				pl.Spec.ReqID,
				consumedInfo.PlacementNS,
				consumedInfo.PlacementName,
			)

			if err := r.Status().Update(ctx, &pl); err != nil {
				klog.ErrorS(err, "Failed to update placement status for duplicate ReqID",
					"name", req.Name)
				return ctrl.Result{}, err
			}

			return ctrl.Result{}, nil
		}
	}

	// The in-memory record is gone after a restart or its TTL, but the status
	// still shows the consumption. Rebuild the record instead of offering the
	// placement again.
	if consumedInStatus(&pl) {
		phase := "Observing"
		if pl.Status.Phase == "Matched" || pl.Status.Phase == "Completed" || pl.Status.Phase == "PartiallyCompleted" || pl.Status.Phase == "Failed" {
			phase = pl.Status.Phase
		}
		cache.MarkReqIDConsumed(pl.Spec.ReqID, pl.Namespace, pl.Name, pl.Namespace, pl.Status.MatchedPodName, phase)
		r.Cache.Delete(pl.Namespace, pl.Name)
		klog.V(3).InfoS("Placement already consumed according to its status, not offering it again",
			"reqID", pl.Spec.ReqID, "placement", pl.Namespace+"/"+pl.Name, "phase", pl.Status.Phase)
		return ctrl.Result{}, nil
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
	if pl.Spec.EvictPod != "" && pl.Status.Phase == "Failed" {
		return ctrl.Result{}, nil
	}

	r.Cache.AddOrUpdate(&pl)

	if r.ClusterState == nil || !r.ClusterState.IsReady() {
		klog.V(3).InfoS("Cluster state not ready, skipping validation")
		return ctrl.Result{RequeueAfter: time.Second}, nil
	}

	// Phase 1: evict the old Pod and wait until it is gone.
	if pl.Spec.EvictPod != "" {
		old, err := r.podToEvict(ctx, &pl)
		if err != nil {
			return ctrl.Result{}, err
		}
		if old != nil {
			return r.evict(ctx, &pl, old, selector)
		}
	}

	// Phase 2: check the target node and GPUs
	nodeExists := r.ClusterState.NodeExists(pl.Spec.NodeName)
	allDevicesValid := true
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
	}

	status := pl.Status.DeepCopy()
	if nodeExists && allDevicesValid && len(pl.Spec.GPUDevices) > 0 {
		status.Phase = "Pending"
		status.Message = "Waiting for pod to be created"
	} else if !nodeExists {
		status.Phase = "Failed"
		status.Message = "Target node does not exist in scheduler cluster"
	} else if !allDevicesValid {
		status.Phase = "Failed"
		status.Message = "One or more GPU devices do not exist on target node"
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
	}

	return ctrl.Result{}, nil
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
	}
	r.Cache.Delete(pl.Namespace, pl.Name)
	return ctrl.Result{}, nil
}

// otherWithReqID returns an older placement that uses the same ReqID, unless it
// failed before a Pod used it. A failed placement gives way to a newer one too.
func (r *PlacementReconciler) otherWithReqID(ctx context.Context, pl *placementv1.HamiPodPlacement) (*placementv1.HamiPodPlacement, error) {
	var all placementv1.HamiPodPlacementList
	if err := r.List(ctx, &all); err != nil {
		return nil, err
	}
	for i := range all.Items {
		other := &all.Items[i]
		if other.Spec.ReqID != pl.Spec.ReqID || (other.Namespace == pl.Namespace && other.Name == pl.Name) ||
			(other.Status.Phase == "Failed" && other.Status.ConsumedAt == nil) {
			continue
		}
		if pl.Status.Phase == "Failed" || other.CreationTimestamp.Before(&pl.CreationTimestamp) || (other.CreationTimestamp.Equal(&pl.CreationTimestamp) &&
			other.Namespace+"/"+other.Name < pl.Namespace+"/"+pl.Name) {
			return other, nil
		}
	}
	return nil, nil
}

// podToEvict returns nil once the Pod is gone. A Pod younger than the placement
// is a replacement that reuses the name, for example of a StatefulSet.
func (r *PlacementReconciler) podToEvict(ctx context.Context, pl *placementv1.HamiPodPlacement) (*corev1.Pod, error) {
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
	for _, spec := range pl.Spec.GPUDevices {
		index, err := parseDeviceSpecFromController(spec)
		if err != nil {
			return err, nil
		}
		if !r.ClusterState.DeviceExistsByIndexOnNode(pl.Spec.NodeName, index) {
			return fmt.Errorf("gpu-%d not found or unhealthy on node %s", index, pl.Spec.NodeName), nil
		}
		indexes = append(indexes, index)
	}
	// A placement can also evict a Pod to make room for another workload, whose
	// needs are not known yet.
	if selector.Matches(labels.Set(pod.Labels)) {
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
		if n := s.Nodes[pl.Spec.NodeName]; n != nil && !labels.SelectorFromSet(hami.NodeSelector).Matches(labels.Set(n.Labels)) {
			return fmt.Errorf("HAMi does not schedule on node %s", n.Name), nil
		}
		if err := planner.CheckTarget(hami.GPUPolicy, s, pod, pl.Spec.NodeName, indexes); !stderrors.Is(err, planner.ErrNotModelled) {
			return err, nil
		}
	}
	return r.ClusterState.CheckMoveCapacity(pl.Namespace, pod.Name, pl.Spec.NodeName, indexes), nil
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
	if pod.DeletionTimestamp == nil {
		// The Pod keeps its own grace period.
		eviction := &policyv1.Eviction{
			ObjectMeta:    metav1.ObjectMeta{Name: pod.Name, Namespace: pod.Namespace},
			DeleteOptions: &metav1.DeleteOptions{Preconditions: metav1.NewUIDPreconditions(string(pod.UID))},
		}
		err := r.SubResource("eviction").Create(ctx, pod, eviction)
		var answer errors.APIStatus
		switch {
		case err == nil, errors.IsNotFound(err), errors.IsConflict(err):
		case !stderrors.As(err, &answer), errors.IsTimeout(err), errors.IsServerTimeout(err), errors.IsServiceUnavailable(err):
			return ctrl.Result{}, err // the eviction may have happened
		default:
			return r.fail(ctx, pl, fmt.Sprintf("Failed to evict old pod %s: %v", pod.Name, err))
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

// findPlacementsForPod finds matching Placements and updates ObservationCache when Pod is created/updated
// Only processes the first Placement with empty PodName (matches user requirement: find only the first one)
func (r *PlacementReconciler) findPlacementsForPod(ctx context.Context, obj client.Object) []reconcile.Request {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		klog.V(4).InfoS("[POD_WATCH] Object is not a Pod, skipping")
		return nil
	}

	if pod.Name == "" {
		klog.V(4).InfoS("[POD_WATCH] Pod has empty name, skipping",
			"namespace", pod.Namespace)
		return nil
	}

	// The evicted Pod still matches the selector while it terminates, and
	// it must not be taken for its replacement.
	if pod.DeletionTimestamp != nil {
		return nil
	}

	obsCache := cache.GetGlobalObservationCache()
	if obsCache == nil {
		klog.V(4).InfoS("[POD_WATCH] Observation cache not initialized")
		return nil
	}

	placementNS, placementName, found := obsCache.FindFirstEmptyPodNamePlacement(
		pod.Namespace,
		pod.Labels,
	)

	if !found {
		return nil
	}

	updated := obsCache.UpdatePodName(placementNS, placementName, pod.Name)
	if updated {
		klog.InfoS("✅ [POD_WATCH_SUCCESS] Successfully updated Pod name via Controller watch",
			"pod", pod.Namespace+"/"+pod.Name,
			"placement", placementNS+"/"+placementName,
			"podLabels", pod.Labels)
	}

	return nil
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
