package eligibility

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
)

const optInLabel = "hami.io/defrag-opt-in"

var now = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

func int32Ptr(v int32) *int32 { return &v }

func boolPtr(v bool) *bool { return &v }

func owner(apiVersion, kind string) []metav1.OwnerReference {
	return []metav1.OwnerReference{{APIVersion: apiVersion, Kind: kind, Name: "owner", Controller: boolPtr(true)}}
}

// movable returns a candidate that passes every rule.
func movable() Candidate {
	return Candidate{
		Pod: &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace:       "team-a",
				Name:            "worker-0",
				Labels:          map[string]string{optInLabel: "true", "app": "worker"},
				Annotations:     map[string]string{},
				OwnerReferences: owner("apps/v1", "ReplicaSet"),
			},
			Spec: corev1.PodSpec{Priority: int32Ptr(100)},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				Conditions: []corev1.PodCondition{{
					Type:               corev1.PodReady,
					Status:             corev1.ConditionTrue,
					LastTransitionTime: metav1.NewTime(now.Add(-time.Hour)),
				}},
			},
		},
		NamespaceLabels: map[string]string{"defrag": "enabled"},
		Devices:         []Device{{UUID: "GPU-0", Mode: HamiCoreMode}},
	}
}

func pdb(namespace string, selector *metav1.LabelSelector, allowed int32) policyv1.PodDisruptionBudget {
	return policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: "pdb"},
		Spec:       policyv1.PodDisruptionBudgetSpec{Selector: selector},
		Status:     policyv1.PodDisruptionBudgetStatus{DisruptionsAllowed: allowed},
	}
}

func TestCheck(t *testing.T) {
	cfg := Config{
		PodSelector:       labels.SelectorFromSet(labels.Set{optInLabel: "true"}),
		NamespaceSelector: labels.SelectorFromSet(labels.Set{"defrag": "enabled"}),
		MinPodAge:         10 * time.Minute,
		Cooldown:          30 * time.Minute,
	}
	workers := &metav1.LabelSelector{MatchLabels: map[string]string{"app": "worker"}}

	for _, tc := range []struct {
		name    string
		change  func(c *Candidate)
		cfg     func(cfg *Config)
		blocked func(p *corev1.Pod)
		want    Reason
	}{
		{name: "movable", want: None},

		{name: "no opt-in label", change: func(c *Candidate) { delete(c.Pod.Labels, optInLabel) }, want: NotOptedIn},
		{name: "opt-in label not true", change: func(c *Candidate) { c.Pod.Labels[optInLabel] = "false" }, want: NotOptedIn},
		{name: "no Pod selector", cfg: func(cfg *Config) { cfg.PodSelector = nil }, want: NotOptedIn},
		{name: "namespace not selected", change: func(c *Candidate) { c.NamespaceLabels = map[string]string{"defrag": "off"} }, want: NamespaceNotSelected},
		{name: "no namespace selector", cfg: func(cfg *Config) { cfg.NamespaceSelector = nil }, want: NamespaceNotSelected},

		{name: "ReplicaSet owner", change: func(c *Candidate) { c.Pod.OwnerReferences = owner("apps/v1", "ReplicaSet") }, want: None},
		{name: "StatefulSet owner", change: func(c *Candidate) { c.Pod.OwnerReferences = owner("apps/v1", "StatefulSet") }, want: None},
		{name: "Job owner", change: func(c *Candidate) { c.Pod.OwnerReferences = owner("batch/v1", "Job") }, want: None},
		{name: "Volcano Job owner", change: func(c *Candidate) { c.Pod.OwnerReferences = owner("batch.volcano.sh/v1alpha1", "Job") }, want: UnsupportedOwner},
		{name: "bare Pod", change: func(c *Candidate) { c.Pod.OwnerReferences = nil }, want: UnsupportedOwner},
		{name: "DaemonSet owner", change: func(c *Candidate) { c.Pod.OwnerReferences = owner("apps/v1", "DaemonSet") }, want: UnsupportedOwner},
		{name: "mirror Pod", change: func(c *Candidate) { c.Pod.OwnerReferences = owner("v1", "Node") }, want: UnsupportedOwner},
		{name: "owner is not the controller", change: func(c *Candidate) {
			c.Pod.OwnerReferences = []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "owner"}}
		}, want: UnsupportedOwner},

		{name: "Pending", change: func(c *Candidate) { c.Pod.Status.Phase = corev1.PodPending }, want: NotReady},
		{name: "not Ready", change: func(c *Candidate) { c.Pod.Status.Conditions[0].Status = corev1.ConditionFalse }, want: NotReady},
		{name: "no Ready condition", change: func(c *Candidate) { c.Pod.Status.Conditions = nil }, want: NotReady},
		{name: "no Ready transition time", change: func(c *Candidate) {
			c.Pod.Status.Conditions[0].LastTransitionTime = metav1.Time{}
		}, want: NotReady},
		{name: "Ready for less than minPodAge", change: func(c *Candidate) {
			c.Pod.Status.Conditions[0].LastTransitionTime = metav1.NewTime(now.Add(-9 * time.Minute))
		}, want: TooYoung},
		{name: "Ready for exactly minPodAge", change: func(c *Candidate) {
			c.Pod.Status.Conditions[0].LastTransitionTime = metav1.NewTime(now.Add(-10 * time.Minute))
		}, want: None},

		{name: "a sibling has to be Ready first", change: func(c *Candidate) { c.WaitsForSibling = true }, want: NotReady},
		{name: "no GPU", change: func(c *Candidate) { c.Devices = nil }, want: NotSingleGPU},
		{name: "two GPUs", change: func(c *Candidate) {
			c.Devices = append(c.Devices, Device{UUID: "GPU-1", Mode: HamiCoreMode})
		}, want: NotSingleGPU},
		{name: "MIG GPU", change: func(c *Candidate) { c.Devices[0].Mode = "mig" }, want: NotHamiCore},
		{name: "unknown mode", change: func(c *Candidate) { c.Devices[0].Mode = "" }, want: NotHamiCore},
		{name: "use-gpuuuid", change: func(c *Candidate) { c.Pod.Annotations["nvidia.com/use-gpuuuid"] = "GPU-0" }, want: Pinned},
		{name: "nouse-gpuuuid", change: func(c *Candidate) { c.Pod.Annotations["nvidia.com/nouse-gpuuuid"] = "GPU-1" }, want: Pinned},
		{name: "use-gputype", change: func(c *Candidate) { c.Pod.Annotations["nvidia.com/use-gputype"] = "L4" }, want: Pinned},
		{name: "nouse-gputype", change: func(c *Candidate) { c.Pod.Annotations["nvidia.com/nouse-gputype"] = "L4" }, want: Pinned},
		{name: "numa-bind", change: func(c *Candidate) { c.Pod.Annotations["nvidia.com/numa-bind"] = "true" }, want: Pinned},

		{name: "pinned by an earlier placement", change: func(c *Candidate) {
			c.Pod.Annotations["nvidia.com/use-gpuuuid"] = "GPU-0"
			c.Pod.Annotations["hami.placement.com/placement"] = "GPU-0,node-1"
		}, want: None},
		{name: "own pin that a placement replaced", change: func(c *Candidate) {
			c.Pod.Annotations["nvidia.com/use-gpuuuid"] = "GPU-0"
			c.Pod.Annotations["hami.placement.com/placement"] = "GPU-0,node-1"
			c.Pod.Annotations["hami.placement.com/original-pin"] = "GPU-1"
		}, want: Pinned},
		{name: "own pin after an earlier placement", change: func(c *Candidate) {
			c.Pod.Annotations["hami.placement.com/placement"] = "GPU-0,node-1"
			c.Pod.Annotations["nvidia.com/use-gputype"] = "L4"
		}, want: Pinned},

		{name: "priority below the blocked Pod", blocked: func(p *corev1.Pod) { p.Spec.Priority = int32Ptr(200) }, want: None},
		{name: "priority above the blocked Pod", blocked: func(p *corev1.Pod) { p.Spec.Priority = int32Ptr(50) }, want: HigherPriority},
		{name: "blocked Pod without priority", blocked: func(p *corev1.Pod) { p.Spec.Priority = nil }, change: func(c *Candidate) { c.Pod.Spec.Priority = int32Ptr(1) }, want: HigherPriority},
		{name: "both without priority", blocked: func(p *corev1.Pod) { p.Spec.Priority = nil }, change: func(c *Candidate) { c.Pod.Spec.Priority = nil }, want: None},

		{name: "system critical", blocked: func(p *corev1.Pod) { p.Spec.Priority = int32Ptr(2000000000) }, change: func(c *Candidate) { c.Pod.Spec.Priority = int32Ptr(2000000000) }, want: SystemCritical},

		{name: "PDB allows a disruption", change: func(c *Candidate) {
			c.PDBs = []policyv1.PodDisruptionBudget{pdb("team-a", workers, 1)}
		}, want: None},
		{name: "PDB allows none", change: func(c *Candidate) {
			c.PDBs = []policyv1.PodDisruptionBudget{pdb("team-a", workers, 0)}
		}, want: DisruptionBudget},
		{name: "two PDBs select the Pod", change: func(c *Candidate) {
			c.PDBs = []policyv1.PodDisruptionBudget{pdb("team-a", workers, 1), pdb("team-a", &metav1.LabelSelector{}, 1)}
		}, want: DisruptionBudget},
		{name: "PDB status is stale", change: func(c *Candidate) {
			stale := pdb("team-a", workers, 1)
			stale.Generation, stale.Status.ObservedGeneration = 2, 1
			c.PDBs = []policyv1.PodDisruptionBudget{stale}
		}, want: DisruptionBudget},
		{name: "PDB selects other Pods", change: func(c *Candidate) {
			c.PDBs = []policyv1.PodDisruptionBudget{pdb("team-a", &metav1.LabelSelector{MatchLabels: map[string]string{"app": "api"}}, 0)}
		}, want: None},
		{name: "PDB without selector", change: func(c *Candidate) {
			c.PDBs = []policyv1.PodDisruptionBudget{pdb("team-a", nil, 0)}
		}, want: None},
		{name: "PDB in another namespace", change: func(c *Candidate) {
			c.PDBs = []policyv1.PodDisruptionBudget{pdb("team-b", workers, 0)}
		}, want: None},
		{name: "PDB selector does not parse", change: func(c *Candidate) {
			bad := &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "app", Operator: "Bogus"}}}
			c.PDBs = []policyv1.PodDisruptionBudget{pdb("team-a", bad, 1)}
		}, want: DisruptionBudget},

		{name: "workload moved within cooldown", change: func(c *Candidate) { c.LastMove = now.Add(-29 * time.Minute) }, want: Cooldown},
		{name: "workload moved before cooldown", change: func(c *Candidate) { c.LastMove = now.Add(-30 * time.Minute) }, want: None},
		{name: "terminating", change: func(c *Candidate) {
			deleted := metav1.NewTime(now)
			c.Pod.DeletionTimestamp = &deleted
		}, want: Terminating},
		{name: "already in a placement", change: func(c *Candidate) { c.InPlacement = true }, want: InPlacement},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := movable()
			if tc.change != nil {
				tc.change(&c)
			}
			caseCfg := cfg
			if tc.cfg != nil {
				tc.cfg(&caseCfg)
			}
			blocked := &corev1.Pod{Spec: corev1.PodSpec{Priority: int32Ptr(100)}}
			if tc.blocked != nil {
				tc.blocked(blocked)
			}
			if got := Check(caseCfg, c, blocked, now); got != tc.want {
				t.Fatalf("Check() = %q, want %q", got, tc.want)
			}
		})
	}
}
