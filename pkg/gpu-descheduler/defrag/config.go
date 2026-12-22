// Package defrag runs the planner in a loop and reports what it would move.
package defrag

import (
	"errors"
	"fmt"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"

	"gpu-descheduler/pkg/gpu-descheduler/eligibility"
)

const (
	ModeDisabled = "Disabled"
	ModeDryRun   = "DryRun"
	ModeExecute  = "Execute"
)

// Config is the chart's defrag values.
type Config struct {
	Mode              string                `json:"mode"`
	Interval          metav1.Duration       `json:"interval"`
	MinPending        metav1.Duration       `json:"minPending"`
	MaxMovesPerPlan   int                   `json:"maxMovesPerPlan"`
	NamespaceSelector *metav1.LabelSelector `json:"namespaceSelector"`
	PodSelector       *metav1.LabelSelector `json:"podSelector"`
	MinPodAge         metav1.Duration       `json:"minPodAge"`
	Cooldown          metav1.Duration       `json:"cooldown"`

	eligibility eligibility.Config
}

// ParseConfig reads and checks the --defrag-config flag. Empty means Disabled.
func ParseConfig(flag string) (Config, error) {
	var c Config
	if err := yaml.UnmarshalStrict([]byte(flag), &c); err != nil {
		return c, err
	}
	switch c.Mode {
	case "", ModeDisabled:
		return Config{Mode: ModeDisabled}, nil
	case ModeDryRun, ModeExecute:
	default:
		return c, fmt.Errorf("mode %q is not supported, use %s, %s or %s", c.Mode, ModeDisabled, ModeDryRun, ModeExecute)
	}
	if c.Interval.Duration < time.Second {
		return c, errors.New("interval must be at least 1s")
	}
	if c.MinPending.Duration < 0 || c.MinPodAge.Duration < 0 || c.Cooldown.Duration < 0 {
		return c, errors.New("minPending, minPodAge and cooldown must not be negative")
	}
	// The placements within the cooldown tell which moves failed.
	if c.Mode == ModeExecute && c.Cooldown.Duration < 2*moveTimeout {
		return c, fmt.Errorf("cooldown must be at least %s in mode %s", 2*moveTimeout, ModeExecute)
	}
	if c.MaxMovesPerPlan < 1 || c.MaxMovesPerPlan > 3 {
		return c, errors.New("maxMovesPerPlan must be 1, 2 or 3")
	}
	pods, err := metav1.LabelSelectorAsSelector(c.PodSelector)
	if err != nil {
		return c, fmt.Errorf("podSelector: %w", err)
	}
	if c.PodSelector == nil || pods.Empty() {
		return c, errors.New("podSelector must not be empty, Pods opt in to a restart")
	}
	if c.NamespaceSelector == nil {
		return c, errors.New("namespaceSelector must be set, {} selects every namespace")
	}
	namespaces, err := metav1.LabelSelectorAsSelector(c.NamespaceSelector)
	if err != nil {
		return c, fmt.Errorf("namespaceSelector: %w", err)
	}
	c.eligibility = eligibility.Config{
		PodSelector: pods, NamespaceSelector: namespaces, MinPodAge: c.MinPodAge.Duration, Cooldown: c.Cooldown.Duration,
	}
	return c, nil
}
