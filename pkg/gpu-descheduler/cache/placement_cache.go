/*
Copyright 2024 The HAMi Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package cache

import (
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"

	placementv1 "gpu-descheduler/pkg/gpu-descheduler/api/v1"
)

// PlacementCache maintains in-memory cache for HamiPodPlacement resources
// Supports fast query of matching placement instructions by namespace + label selector
type PlacementCache struct {
	mu         sync.RWMutex
	placements map[string]*placementv1.HamiPodPlacement // key: namespace/name
}

// NewPlacementCache creates an empty placement cache instance
func NewPlacementCache() *PlacementCache {
	return &PlacementCache{
		placements: make(map[string]*placementv1.HamiPodPlacement),
	}
}

// AddOrUpdate adds or updates a placement record
func (pc *PlacementCache) AddOrUpdate(placement *placementv1.HamiPodPlacement) {
	key := cacheKey(placement.Namespace, placement.Name)

	pc.mu.Lock()
	defer pc.mu.Unlock()

	pc.placements[key] = placement.DeepCopy()
	klog.V(3).InfoS("Cache updated",
		"namespace", placement.Namespace,
		"name", placement.Name,
		"reqID", placement.Spec.ReqID,
		"nodeName", placement.Spec.NodeName,
		"gpuDevices", len(placement.Spec.GPUDevices))
}

// Delete deletes the record for the specified key
func (pc *PlacementCache) Delete(namespace, name string) {
	key := cacheKey(namespace, name)

	pc.mu.Lock()
	defer pc.mu.Unlock()

	if _, exists := pc.placements[key]; exists {
		delete(pc.placements, key)
		klog.V(3).InfoS("Cache entry deleted",
			"namespace", namespace,
			"name", name)
	}
}

// Get retrieves a single record by namespace and name (returns deep copy)
func (pc *PlacementCache) Get(namespace, name string) (*placementv1.HamiPodPlacement, bool) {
	pc.mu.RLock()
	defer pc.mu.RUnlock()

	if pl, ok := pc.placements[cacheKey(namespace, name)]; ok {
		return pl.DeepCopy(), true
	}
	return nil, false
}

// FindMatchingPlacements finds placements that match given Pod labels and have active status
// Returns all matching placements (there may be multiple)
func (pc *PlacementCache) FindMatchingPlacements(namespace string, podLabels map[string]string) []*placementv1.HamiPodPlacement {
	pc.mu.RLock()
	defer pc.mu.RUnlock()

	var matched []*placementv1.HamiPodPlacement

	for key, pl := range pc.placements {
		// Only search within the same namespace
		if extractNamespace(key) != namespace {
			continue
		}

		// Skip completed or failed instructions
		if isTerminalOrMatchedPhase(pl.Status.Phase) {
			continue
		}

		// Match label selector
		sel, err := metav1.LabelSelectorAsSelector(&pl.Spec.PodSelector)
		if err != nil {
			klog.V(4).ErrorS(err, "Invalid label selector in cached placement",
				"key", key)
			continue
		}

		if sel.Matches(labels.Set(podLabels)) {
			matched = append(matched, pl.DeepCopy())
		}
	}

	// Callers take the first match, so the oldest placement wins instead of
	// whatever the map iteration returns first.
	sort.Slice(matched, func(i, j int) bool {
		ti, tj := matched[i].CreationTimestamp, matched[j].CreationTimestamp
		if !ti.Equal(&tj) {
			return ti.Before(&tj)
		}
		return matched[i].Name < matched[j].Name
	})
	return matched
}

// FindByReqID finds placement by reqID (global search, cross-namespace)
func (pc *PlacementCache) FindByReqID(reqID string) (*placementv1.HamiPodPlacement, bool) {
	pc.mu.RLock()
	defer pc.mu.RUnlock()

	for _, pl := range pc.placements {
		if pl.Spec.ReqID == reqID {
			return pl.DeepCopy(), true
		}
	}
	return nil, false
}

// ListAll returns all cached placements (for debugging or management interfaces)
func (pc *PlacementCache) ListAll() []*placementv1.HamiPodPlacement {
	pc.mu.RLock()
	defer pc.mu.RUnlock()

	result := make([]*placementv1.HamiPodPlacement, 0, len(pc.placements))
	for _, pl := range pc.placements {
		result = append(result, pl.DeepCopy())
	}
	return result
}

// ListByNamespace returns all placements under the specified namespace
func (pc *PlacementCache) ListByNamespace(namespace string) []*placementv1.HamiPodPlacement {
	pc.mu.RLock()
	defer pc.mu.RUnlock()

	var result []*placementv1.HamiPodPlacement
	for key, pl := range pc.placements {
		if extractNamespace(key) == namespace {
			result = append(result, pl.DeepCopy())
		}
	}
	return result
}

// Count returns the total number of records in cache
func (pc *PlacementCache) Count() int {
	pc.mu.RLock()
	defer pc.mu.RUnlock()
	return len(pc.placements)
}

// Clear clears the entire cache (mainly used for testing)
func (pc *PlacementCache) Clear() {
	pc.mu.Lock()
	defer pc.mu.Unlock()
	pc.placements = make(map[string]*placementv1.HamiPodPlacement)
}

// Helper function: generate cache key
func cacheKey(namespace, name string) string {
	return namespace + "/" + name
}

// Helper function: extract namespace from cache key
func extractNamespace(key string) string {
	for i := 0; i < len(key); i++ {
		if key[i] == '/' {
			return key[:i]
		}
	}
	return key
}

// Helper function: check if it's a terminal phase (no further processing needed)
func isTerminalOrMatchedPhase(phase string) bool {
	switch phase {
	case "Completed", "Failed", "Matched", "PartiallyCompleted":
		return true
	default:
		return false
	}
}

// consumedReqIDs records all consumed ReqIDs by <namespace>/<reqID>, so that no
// tenant can use up the ReqID of another one.
// Used to implement strong consistency idempotency based on ReqID
var (
	consumedReqMu  sync.RWMutex
	consumedReqIDs = make(map[string]ConsumedReqInfo)
)

// ConsumedReqIDTTL defines the expiration time for ReqID records (default 24 hours)
// Records exceeding this time will be automatically cleaned up to prevent unlimited memory growth
const ConsumedReqIDTTL = 24 * time.Hour

// admissionGrace is how long an admitted Pod may take to appear. The API server
// gives up on a request after a minute, so then the Pod was refused, for example
// by a quota. The rest is for a slow watch.
const admissionGrace = 90 * time.Second

// PlacementRefAnnotation names the placement a Pod was created with, as <name>/<uid>.
const PlacementRefAnnotation = "hami.placement.com/placement-ref"

// PlacementUIDLabel has the UID of the placement a Pod was created with. Unlike
// the podSelector of the placement it matches no other Pod of the workload.
const PlacementUIDLabel = "hami.placement.com/placement-uid"

// OriginalPinAnnotation keeps the GPUs the user pinned the Pod to, which the
// webhook replaces with the target.
const OriginalPinAnnotation = "hami.placement.com/original-pin"

// SchedulerName is the scheduler a Pod has to use to get a placement.
const SchedulerName = "hami-scheduler"

// PlacementRef returns the value of PlacementRefAnnotation.
func PlacementRef(pl *placementv1.HamiPodPlacement) string {
	return pl.Name + "/" + string(pl.UID)
}

// cleanupInterval defines the cleanup task execution interval (default: check once per hour)
const cleanupInterval = 1 * time.Hour

// ConsumedReqInfo records detailed information about ReqID consumption
type ConsumedReqInfo struct {
	ReqID         string
	PlacementNS   string
	PlacementName string
	PodNamespace  string
	PodName       string
	ConsumedAt    time.Time
	Phase         string // "Observing" until the Pod appears, then the placement's phase
	// Generation is the placement's metadata.generation when it was consumed.
	// Zero means unknown, for example state loaded from an older file.
	Generation int64
	// PlacementUID tells a placement from a later one with the same name. Empty
	// means unknown.
	PlacementUID types.UID
}

// Abandoned reports whether the admitted Pod never appeared.
func (i ConsumedReqInfo) Abandoned() bool {
	return i.Phase == "Observing" && time.Since(i.ConsumedAt) > admissionGrace
}

// IsReqIDConsumed checks if the ReqID has been consumed
func IsReqIDConsumed(namespace, reqID string) bool {
	consumedReqMu.RLock()
	defer consumedReqMu.RUnlock()

	_, exists := consumedReqIDs[cacheKey(namespace, reqID)]
	return exists
}

// GetReqIDConsumptionInfo gets ReqID consumption details
func GetReqIDConsumptionInfo(namespace, reqID string) (ConsumedReqInfo, bool) {
	consumedReqMu.RLock()
	defer consumedReqMu.RUnlock()

	if info, exists := consumedReqIDs[cacheKey(namespace, reqID)]; exists {
		return info, true
	}
	return ConsumedReqInfo{}, false
}

// MarkReqIDConsumed marks ReqID as consumed. The placement status is the
// durable record; the controller rebuilds this one from it after a restart.
func MarkReqIDConsumed(reqID, placementNS, placementName, podNS, podName, phase string) {
	consumedReqMu.Lock()
	defer consumedReqMu.Unlock()

	now, key := time.Now(), cacheKey(placementNS, reqID)
	if existing, exists := consumedReqIDs[key]; exists {
		klog.V(3).InfoS("Updating consumed ReqID info",
			"reqID", reqID,
			"oldPhase", existing.Phase,
			"newPhase", phase)
		existing.Phase = phase
		existing.PodNamespace = podNS
		existing.PodName = podName
		consumedReqIDs[key] = existing
	} else {
		consumedReqIDs[key] = ConsumedReqInfo{
			ReqID:         reqID,
			PlacementNS:   placementNS,
			PlacementName: placementName,
			PodNamespace:  podNS,
			PodName:       podName,
			ConsumedAt:    now,
			Phase:         phase,
		}
		klog.V(3).InfoS("Marked ReqID as consumed",
			"reqID", reqID,
			"placement", placementNS+"/"+placementName,
			"pod", podNS+"/"+podName,
			"phase", phase)
	}
}

// UnmarkReqIDConsumed unmarks (only used when failed and retry is needed)
func UnmarkReqIDConsumed(namespace, reqID string) {
	consumedReqMu.Lock()
	defer consumedReqMu.Unlock()

	key := cacheKey(namespace, reqID)
	if _, exists := consumedReqIDs[key]; exists {
		delete(consumedReqIDs, key)
		klog.V(3).InfoS("Unmarked ReqID as consumed (allowed retry)",
			"reqID", reqID)
	}
}

// CleanExpiredConsumedReqIDs deletes the records older than ConsumedReqIDTTL,
// so memory does not grow without bound.
func CleanExpiredConsumedReqIDs() int {
	consumedReqMu.Lock()
	defer consumedReqMu.Unlock()

	now := time.Now()
	expiredKeys := make([]string, 0)

	for key, info := range consumedReqIDs {
		if now.Sub(info.ConsumedAt) > ConsumedReqIDTTL {
			expiredKeys = append(expiredKeys, key)
		}
	}

	if len(expiredKeys) == 0 {
		klog.V(3).InfoS("No expired ReqID records to clean",
			"totalRecords", len(consumedReqIDs),
			"ttl", ConsumedReqIDTTL)
		return 0
	}

	for _, key := range expiredKeys {
		info := consumedReqIDs[key]
		klog.V(2).InfoS("🗑️ [CLEANUP] Removing expired ReqID record",
			"reqID", info.ReqID,
			"placement", info.PlacementNS+"/"+info.PlacementName,
			"pod", info.PodNamespace+"/"+info.PodName,
			"consumedAt", info.ConsumedAt.Format(time.RFC3339),
			"age", now.Sub(info.ConsumedAt).Round(time.Second),
			"phase", info.Phase)
		delete(consumedReqIDs, key)
	}

	cleanedCount := len(expiredKeys)

	klog.InfoS("✅ [CLEANUP_COMPLETE] Cleaned expired ReqID records",
		"cleanedCount", cleanedCount,
		"remainingCount", len(consumedReqIDs),
		"ttl", ConsumedReqIDTTL)

	return cleanedCount
}

// StartConsumedReqIDCleanup starts a background goroutine for periodic cleanup of expired ReqIDs
// Should be called once at program startup, will execute cleanup every cleanupInterval
func StartConsumedReqIDCleanup(stopCh <-chan struct{}) {
	klog.InfoS("Starting consumed ReqID cleanup goroutine",
		"cleanupInterval", cleanupInterval,
		"ttl", ConsumedReqIDTTL)

	go func() {
		ticker := time.NewTicker(cleanupInterval)
		defer ticker.Stop()

		for {
			select {
			case <-stopCh:
				klog.InfoS("Stopping consumed ReqID cleanup goroutine")
				return
			case <-ticker.C:
				if cleaned := CleanExpiredConsumedReqIDs(); cleaned > 0 {
					klog.V(1).InfoS("Periodic cleanup completed",
						"cleaned", cleaned)
				}
			}
		}
	}()
}

// ListAllConsumedReqIDs lists all consumed ReqIDs (for debugging)
func ListAllConsumedReqIDs() []ConsumedReqInfo {
	consumedReqMu.RLock()
	defer consumedReqMu.RUnlock()

	result := make([]ConsumedReqInfo, 0, len(consumedReqIDs))
	for _, info := range consumedReqIDs {
		result = append(result, info)
	}
	return result
}

// ==================== Global Cache Manager ====================

// globalCacheManager globally unique cache instance
var globalCacheManager *PlacementCache

// InitGlobalCache initializes global cache instance (should be called once at program startup)
func InitGlobalCache() *PlacementCache {
	if globalCacheManager == nil {
		globalCacheManager = NewPlacementCache()
		klog.InfoS("Global placement cache initialized")
	}
	return globalCacheManager
}

// GetGlobalCache gets global cache instance (auto-creates if not initialized)
func GetGlobalCache() *PlacementCache {
	if globalCacheManager == nil {
		return InitGlobalCache()
	}
	return globalCacheManager
}

// ==================== Convenience Functions for Webhook ====================

// PlacementsForPod returns the matching placements that no other Pod used, oldest first.
func PlacementsForPod(pod *corev1.Pod) []*placementv1.HamiPodPlacement {
	return slices.DeleteFunc(GetGlobalCache().FindMatchingPlacements(pod.Namespace, pod.Labels), used)
}

func used(pl *placementv1.HamiPodPlacement) bool {
	info, consumed := GetReqIDConsumptionInfo(pl.Namespace, pl.Spec.ReqID)
	return consumed && !info.Abandoned()
}

// Consume gives the placement to the Pod. It returns false when the placement
// was used, edited or deleted since PlacementsForPod. The controller drops it
// from the cache once the Pod appears.
func Consume(pl *placementv1.HamiPodPlacement, pod *corev1.Pod) bool {
	now, ok := GetGlobalCache().Get(pl.Namespace, pl.Name)
	if !ok || now.UID != pl.UID || now.Generation != pl.Generation || used(now) {
		return false
	}
	klog.InfoS("[PLACEMENT_CONSUMED] Found and consuming placement (single-use guarantee)",
		"placement", pl.Namespace+"/"+pl.Name, "pod", pod.Namespace+"/"+pod.Name,
		"reqID", pl.Spec.ReqID, "nodeName", pl.Spec.NodeName, "gpuDevices", pl.Spec.GPUDevices)
	UnmarkReqIDConsumed(pl.Namespace, pl.Spec.ReqID)
	MarkReqIDConsumed(pl.Spec.ReqID, pl.Namespace, pl.Name, pod.Namespace, pod.Name, "Observing")
	setConsumedPlacement(pl)
	return true
}

// JustPlaced reports whether the Pod got its placement in this same request. The
// API server calls the webhook again when a later one changes the Pod.
func JustPlaced(pod *corev1.Pod) bool {
	_, uid, _ := strings.Cut(pod.Annotations[PlacementRefAnnotation], "/")
	consumedReqMu.RLock()
	defer consumedReqMu.RUnlock()
	for _, info := range consumedReqIDs {
		if uid != "" && string(info.PlacementUID) == uid && info.Phase == "Observing" {
			return true
		}
	}
	return false
}

// setConsumedPlacement records which placement consumed its ReqID, and at which generation.
func setConsumedPlacement(pl *placementv1.HamiPodPlacement) {
	consumedReqMu.Lock()
	defer consumedReqMu.Unlock()
	key := cacheKey(pl.Namespace, pl.Spec.ReqID)
	if info, ok := consumedReqIDs[key]; ok {
		info.Generation, info.PlacementUID = pl.Generation, pl.UID
		consumedReqIDs[key] = info
	}
}
