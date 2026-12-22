package uuidkey

import "testing"

func TestBuild(t *testing.T) {
	for _, tc := range []struct {
		name, deviceType, vendor, want string
	}{
		// HAMi's AMD backend reads amd.com/use-gpu-uuid; the use-gpuuuid
		// spelling would be ignored and the pod unpinned.
		{"amd by vendor", "", "AMD", "amd.com/use-gpu-uuid"},
		{"amd by registered type", "AMD Radeon Graphics", "", "amd.com/use-gpu-uuid"},
		{"amd by vendor and type", "AMD Radeon Graphics", "AMD", "amd.com/use-gpu-uuid"},
		{"amd lower case vendor", "", "amd", "amd.com/use-gpu-uuid"},
		{"vastai keeps its key", "", "VASTAI", "vastaitech.com/use-gpuuuid"},
		{"metax keeps its key", "", "METAX", "metax-tech.com/use-gpuuuid"},
		{"cambricon", "MLU370-X8", "unknown", "cambricon.com/use-gpuuuid"},
		{"hygon", "HCU-K100", "unknown", "hygon.com/use-gpuuuid"},
		{"kunlun", "XPU", "unknown", "baidu.com/use-gpuuuid"},
		{"ascend", "Ascend910B3", "unknown", "hami.io/use-Ascend910B3-uuid"},
		{"iluvatar V100", "MR-V100", "nvidia", "hami.io/use-MR-V100-uuid"},
		{"iluvatar V150", "BI-V150", "unknown", "hami.io/use-BI-V150-uuid"},
		{"aws", "AWSNeuron", "unknown", "aws.amazon.com/use-neuron-uuid"},
		{"not pinnable", "GCU", "unknown", ""},
		{"unknown vendor falls back to <vendor>.com", "", "acme", "acme.com/use-gpuuuid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := Build(tc.deviceType, tc.vendor); got != tc.want {
				t.Fatalf("Build(%q, %q) = %q, want %q", tc.deviceType, tc.vendor, got, tc.want)
			}
		})
	}
}
