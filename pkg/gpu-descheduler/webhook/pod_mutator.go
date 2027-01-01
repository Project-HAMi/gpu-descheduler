package webhook

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"

	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	placementv1 "gpu-descheduler/pkg/gpu-descheduler/api/v1"
	"gpu-descheduler/pkg/gpu-descheduler/cache"
	clusterstate "gpu-descheduler/pkg/gpu-descheduler/cluster_state"
	"gpu-descheduler/pkg/gpu-descheduler/snapshot"
	"gpu-descheduler/pkg/gpu-descheduler/uuidkey"
)

// +kubebuilder:webhook:path=/mutate,mutating=true,failurePolicy=fail,sideEffects=NoneOnDryRun,groups="",resources=pods,verbs=create,versions=v1,name=gpu-descheduler.k8s.io,admissionReviewVersions=v1

// admitMu serializes placement lookup and consumption across admission requests.
var admitMu sync.Mutex

// PodMutator implements the admission.Handler interface
type PodMutator struct {
	Client       client.Client
	Decoder      admission.Decoder
	ClusterState *clusterstate.ClusterState
}

// Handle processes the AdmissionReview request
func (m *PodMutator) Handle(ctx context.Context, req admission.Request) admission.Response {
	klog.InfoS("[WEBHOOK_TRIGGERED] Webhook triggered",
		"operation", req.Operation,
		"namespace", req.Namespace,
		"name", req.Name)

	pod := &corev1.Pod{}
	if err := m.Decoder.Decode(req, pod); err != nil {
		klog.Errorf("decode pod failed: %v", err)
		return admission.Errored(http.StatusBadRequest, err)
	}

	klog.InfoS("[POD_DECODED] Pod decoded successfully",
		"namespace", pod.Namespace,
		"name", pod.Name,
		"labels", pod.Labels)

	if req.Operation != "CREATE" {
		klog.V(3).InfoS("[SKIP_NOT_CREATE] Not CREATE operation, skip")
		return admission.Allowed("operation is not CREATE")
	}

	// Check if Pod uses hami-scheduler
	if pod.Spec.SchedulerName != cache.SchedulerName && pod.Spec.SchedulerName != "" {
		klog.V(3).InfoS("[SKIP_SCHEDULER_NAME] Skipping non-hami-scheduler Pod",
			"namespace", pod.Namespace,
			"name", pod.Name,
			"schedulerName", pod.Spec.SchedulerName)
		return admission.Allowed("not using hami-scheduler")
	}

	klog.InfoS("[SCHEDULER_CHECK] Pod uses hami-scheduler, continuing",
		"namespace", pod.Namespace,
		"name", pod.Name,
		"schedulerName", pod.Spec.SchedulerName)

	if cache.JustPlaced(pod) {
		return admission.Allowed("placed by an earlier call for this request")
	}

	dryRun := req.DryRun != nil && *req.DryRun

	// Peek first and consume only after the target GPUs resolve, so a request
	// that is rejected does not use up the placement. The lock keeps two
	// concurrent requests from consuming the same placement in between.
	admitMu.Lock()
	defer admitMu.Unlock()
	var placement *placementv1.HamiPodPlacement
	var gpuUUIDs, warnings []string
	var annotationKey string
	for _, pl := range cache.PlacementsForPod(pod) {
		var err error
		if gpuUUIDs, annotationKey, err = m.resolveGPUDeviceUUIDsWithKey(ctx, pl.Spec.NodeName, pl.Spec.GPUDevices); err == nil {
			placement = pl
			break
		}
		klog.ErrorS(err, "Placement does not resolve, trying the next one", "namespace", pod.Namespace, "podName", pod.Name, "placement", pl.Name)
		warnings = append(warnings, fmt.Sprintf("HamiPodPlacement %s was not applied: %v", pl.Name, err))
	}

	if placement == nil {
		klog.InfoS("[NO_MATCHING_PLACEMENT] No matching placement found, skip webhook processing",
			"namespace", pod.Namespace,
			"podName", pod.Name,
			"podLabels", pod.Labels)
		return admission.Allowed("no matching placement - cache is authoritative").WithWarnings(warnings...)
	}

	klog.InfoS("[PLACEMENT_SELECTED] Selected placement for annotation injection",
		"namespace", pod.Namespace,
		"podName", pod.Name,
		"selectedPlacement", placement.Name,
		"placementPhase", placement.Status.Phase,
		"reqID", placement.Spec.ReqID,
		"targetNode", placement.Spec.NodeName,
		"gpuDevices", placement.Spec.GPUDevices)

	annotations := map[string]string{}

	annotations[cache.PlacementRefAnnotation] = cache.PlacementRef(placement)

	klog.InfoS("[MATCHED_POD_RECORDING] Pod matched to Placement in Webhook phase",
		"podNamespace", pod.Namespace,
		"podName", pod.Name,
		"placement", placement.Namespace+"/"+placement.Name,
		"note", "Pod UID will be available after creation in Controller phase")

	if pin, ok := pod.Annotations[annotationKey]; ok {
		annotations[cache.OriginalPinAnnotation] = pin
	}
	uuids, nodeName := strings.Join(gpuUUIDs, ","), placement.Spec.NodeName
	annotations[annotationKey] = uuids
	annotations["hami.placement.com/placement"] = uuids + "," + nodeName
	annotations["hami.placement.com/target-node"] = nodeName

	if !dryRun {
		// The API server no longer waits for this answer, so the Pod would not get the patch.
		if ctx.Err() != nil {
			return admission.Errored(http.StatusRequestTimeout, ctx.Err())
		}
		if !cache.Consume(placement, pod) {
			klog.ErrorS(nil, "Placement changed while admitting the Pod, not patching",
				"namespace", pod.Namespace, "podName", pod.Name, "placement", placement.Name)
			return admission.Allowed("placement changed during admission")
		}
	}

	klog.InfoS("[ANNOTATIONS_READY] Annotations ready to inject",
		"namespace", pod.Namespace,
		"podName", pod.Name,
		"annotationCount", len(annotations),
		"annotations", annotations)

	patches := append(buildPatches("annotations", pod.Annotations, annotations),
		buildPatches("labels", pod.Labels, map[string]string{cache.PlacementUIDLabel: string(placement.UID)})...)

	klog.InfoS("[SUCCESS] Webhook processing completed, returning Patch response",
		"namespace", pod.Namespace,
		"podName", pod.Name,
		"reqID", placement.Spec.ReqID,
		"patchCount", len(patches))

	patchBytes, err := json.Marshal(patches)
	if err != nil {
		klog.Errorf("marshal patches failed: %v", err)
		return admission.Errored(http.StatusInternalServerError, err)
	}

	klog.V(3).InfoS("[PATCH_CONTENT] Generated JSON Patch",
		"patchSize", len(patchBytes),
		"patchContent", string(patchBytes))

	pt := admissionv1.PatchTypeJSONPatch
	resp := admission.Response{
		AdmissionResponse: admissionv1.AdmissionResponse{
			Patch:     patchBytes,
			PatchType: &pt,
			Warnings:  warnings,
			Allowed:   true,
			Result: &metav1.Status{
				Status: "Success",
			},
		},
	}

	klog.InfoS("[RESPONSE_DETAILS] Admission response details",
		"allowed", resp.Allowed,
		"patchLen", len(resp.Patch))

	return resp
}

func buildPatches(field string, existing, toAdd map[string]string) (patches []map[string]interface{}) {
	if len(existing) == 0 {
		patches = append(patches, map[string]interface{}{
			"op":    "add",
			"path":  "/metadata/" + field,
			"value": toAdd,
		})
	} else {
		for k, v := range toAdd {
			escaped := strings.ReplaceAll(k, "/", "~1")
			patches = append(patches, map[string]interface{}{
				"op":    "add",
				"path":  fmt.Sprintf("/metadata/%s/%s", field, escaped),
				"value": v,
			})
		}
	}
	return patches
}

// parseDeviceSpec parses device spec in format "gpu-0/70"
// Returns: deviceIndex (device index), corePercentage (compute percentage), error
// Example: "gpu-0/70" -> (deviceIndex=0, corePercentage=70, err=nil)
func parseDeviceSpec(deviceSpec string) (deviceIndex uint, corePercentage int, err error) {
	parts := strings.Split(deviceSpec, "/")
	if len(parts) < 1 || len(parts) > 2 {
		err = fmt.Errorf("invalid device spec format: %s, expected format: gpu-<index> or gpu-<index>/<core%%>", deviceSpec)
		return
	}

	indexPart := strings.TrimSpace(parts[0])

	if !strings.HasPrefix(indexPart, "gpu-") {
		err = fmt.Errorf("invalid device index format: %s, expected prefix: gpu-", indexPart)
		return
	}

	indexStr := strings.TrimPrefix(indexPart, "gpu-")
	rawIndex, parseErr := strconv.ParseUint(indexStr, 10, 32)
	if parseErr != nil {
		err = fmt.Errorf("invalid device index number in %s: %v", indexStr, parseErr)
		return
	}
	deviceIndex = uint(rawIndex)

	if len(parts) == 2 {
		corePart := strings.TrimSpace(parts[1])
		corePercentage, err = strconv.Atoi(corePart)
		if err != nil {
			err = fmt.Errorf("invalid core percentage in %s: %v", corePart, err)
			return
		}
	} else {
		corePercentage = 100
	}

	return
}

// resolveGPUDeviceUUIDsWithKey converts device spec list to real GPU UUID list and returns correct annotation key
// Input: nodeName="aitem-node", deviceSpecs=["gpu-0/70", "gpu-1/70"]
// Improved: Returns comprehensive error list instead of failing on first error
func (m *PodMutator) resolveGPUDeviceUUIDsWithKey(ctx context.Context, nodeName string, deviceSpecs []string) (uuids []string, annotationKey string, err error) {
	var node corev1.Node
	if err := m.Client.Get(ctx, client.ObjectKey{Name: nodeName}, &node); apierrors.IsNotFound(err) {
		return nil, "", fmt.Errorf("node %s does not exist", nodeName)
	} else if err != nil {
		return nil, "", err
	}
	var validationErrors []string

	for i, spec := range deviceSpecs {
		deviceIndex, corePercentage, parseErr := parseDeviceSpec(spec)
		if parseErr != nil {
			errMsg := fmt.Sprintf("gpuDevices[%d]: invalid format '%s' - %v", i, spec, parseErr)
			validationErrors = append(validationErrors, errMsg)
			klog.Warningf("Failed to parse device spec %s: %v", spec, parseErr)
			continue
		}

		klog.V(4).InfoS("Looking up device by index",
			"nodeName", nodeName,
			"deviceIndex", deviceIndex,
			"corePercentage", corePercentage)

		deviceInfo, found := m.ClusterState.GetDeviceInfoByIndexOnNode(nodeName, deviceIndex)
		if !found {
			errMsg := fmt.Sprintf("gpuDevices[%d]: device index %d not found on node '%s' (node may not exist, device index out of range or not unique)", i, deviceIndex, nodeName)
			validationErrors = append(validationErrors, errMsg)
			klog.Errorf("Device index %d not found on node %s", deviceIndex, nodeName)
			continue
		}

		if err := snapshot.CheckHealth(&node, deviceInfo.ID); err != nil {
			validationErrors = append(validationErrors, fmt.Sprintf("gpuDevices[%d]: %v", i, err))
			continue
		}

		uuids = append(uuids, deviceInfo.ID)

		key := uuidkey.Build(deviceInfo.Type, deviceInfo.DeviceVendor)
		switch {
		case key == "":
			validationErrors = append(validationErrors, fmt.Sprintf("gpuDevices[%d]: HAMi cannot pin a Pod to a device of type %s", i, deviceInfo.Type))
		case annotationKey == "":
			annotationKey = key
		case key != annotationKey:
			validationErrors = append(validationErrors, fmt.Sprintf("gpuDevices[%d]: %s is pinned with %s, the others with %s", i, deviceInfo.Type, key, annotationKey))
		}

		klog.V(3).InfoS("Resolved device index to UUID",
			"nodeName", nodeName,
			"deviceIndex", deviceIndex,
			"corePercentage", corePercentage,
			"resolvedUUID", deviceInfo.ID,
			"deviceType", deviceInfo.Type,
			"deviceVendor", deviceInfo.DeviceVendor,
			"annotationKey", annotationKey)
	}

	if len(validationErrors) > 0 {
		errorSummary := fmt.Sprintf("GPU device validation failed for node '%s':\n%s\nTotal errors: %d/%d devices",
			nodeName,
			strings.Join(validationErrors, "\n"),
			len(validationErrors),
			len(deviceSpecs))
		err = fmt.Errorf("%s", errorSummary)
		return
	}

	return
}
