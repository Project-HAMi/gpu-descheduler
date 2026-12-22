package defrag

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/spf13/pflag"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/kubernetes"

	"gpu-descheduler/pkg/gpu-descheduler/snapshot"
)

// HAMi are the settings of the running HAMi scheduler that decide what fits.
type HAMi struct {
	Device        snapshot.Config
	SchedulerName string
	GPUPolicy     string
	NodeSelector  map[string]string
	// Reservations tells whether HAMi holds GPUReservations.
	Reservations bool
}

// ReadHAMi reads the ConfigMap <service>-device of HAMi's chart and the flags of
// the scheduler Pod behind the Service. Guessing defaults could give plans that
// HAMi refuses, so anything missing is an error.
func ReadHAMi(ctx context.Context, c kubernetes.Interface, namespace, service string) (HAMi, error) {
	var h HAMi
	cm, err := c.CoreV1().ConfigMaps(namespace).Get(ctx, service+"-device", metav1.GetOptions{})
	if err != nil {
		return h, fmt.Errorf("read HAMi's device config: %w", err)
	}
	file, ok := cm.Data["device-config.yaml"]
	if !ok {
		return h, fmt.Errorf("ConfigMap %s/%s has no device-config.yaml", namespace, cm.Name)
	}
	if h.Device, err = snapshot.ParseConfig([]byte(file)); err != nil {
		return h, err
	}

	svc, err := c.CoreV1().Services(namespace).Get(ctx, service, metav1.GetOptions{})
	if err != nil {
		return h, fmt.Errorf("find HAMi's scheduler: %w", err)
	}
	if len(svc.Spec.Selector) == 0 {
		return h, fmt.Errorf("the Service %s/%s selects no Pods", namespace, service)
	}
	pods, err := c.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: labels.FormatLabels(svc.Spec.Selector)})
	if err != nil {
		return h, fmt.Errorf("find HAMi's scheduler: %w", err)
	}
	for _, pod := range pods.Items {
		// Without a ready Pod HAMi's webhook does not answer, and a replacement
		// would go to the default scheduler.
		if pod.DeletionTimestamp != nil || !slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
			return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
		}) {
			continue
		}
		for _, container := range pod.Spec.Containers {
			args := slices.Concat(container.Command, container.Args)
			if slices.ContainsFunc(args, func(arg string) bool { return strings.HasPrefix(arg, "--device-config-file") }) {
				return h, h.parseFlags(args)
			}
		}
	}
	return h, errors.New("found no ready HAMi scheduler Pod")
}

// parseFlags reads the flags like HAMi does, with its defaults.
func (h *HAMi) parseFlags(args []string) error {
	flags := pflag.NewFlagSet("hami", pflag.ContinueOnError)
	flags.ParseErrorsAllowlist.UnknownFlags = true
	flags.StringVar(&h.SchedulerName, "scheduler-name", "hami-scheduler", "")
	flags.StringVar(&h.GPUPolicy, "gpu-scheduler-policy", "spread", "")
	flags.StringToStringVar(&h.NodeSelector, "node-label-selector", nil, "")
	flags.BoolVar(&h.Reservations, "gpu-reservations", false, "")
	if err := flags.Parse(args); err != nil {
		return fmt.Errorf("read the flags of HAMi's scheduler: %w", err)
	}
	return nil
}
