package snapshot

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/yaml"
)

// Config is the part of the nvidia section in HAMi's device-config.yaml that
// decides what a Pod requests.
type Config struct {
	CountName         corev1.ResourceName `json:"resourceCountName"`
	MemoryName        corev1.ResourceName `json:"resourceMemoryName"`
	MemoryPercentName corev1.ResourceName `json:"resourceMemoryPercentageName"`
	CoreName          corev1.ResourceName `json:"resourceCoreName"`
	PriorityName      corev1.ResourceName `json:"resourcePriorityName"`
	MemoryFactor      int64               `json:"memoryFactor"`
	DefaultMemory     int64               `json:"defaultMemory"` // MiB, 0 is the whole GPU
	DefaultCores      int64               `json:"defaultCores"`
}

// DefaultConfig returns the defaults of HAMi's chart.
func DefaultConfig() Config {
	return Config{
		CountName:         "nvidia.com/gpu",
		MemoryName:        "nvidia.com/gpumem",
		MemoryPercentName: "nvidia.com/gpumem-percentage",
		CoreName:          "nvidia.com/gpucores",
		PriorityName:      "nvidia.com/priority",
		MemoryFactor:      1,
	}
}

// ParseConfig reads HAMi's device-config.yaml.
func ParseConfig(deviceConfig []byte) (Config, error) {
	file := struct {
		Nvidia Config `json:"nvidia"`
	}{Nvidia: DefaultConfig()}
	if err := yaml.Unmarshal(deviceConfig, &file); err != nil {
		return Config{}, fmt.Errorf("parse HAMi device config: %w", err)
	}
	return file.Nvidia, nil
}
