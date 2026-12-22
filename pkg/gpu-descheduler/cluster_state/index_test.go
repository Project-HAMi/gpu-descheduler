package clusterstate

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// Both vendors of the node have a GPU 0, so gpu-0 could pin a Pod to the wrong one.
func TestIndexOfTwoVendors(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`hami_node_gpu_overview{node="n",device_uuid="GPU-a",device_index="0",device_cores="100",device_memory_limit="1024",device_type="NVIDIA A100"} 0
hami_node_gpu_overview{node="n",device_uuid="GPU-b",device_index="1",device_cores="100",device_memory_limit="1024",device_type="NVIDIA A100"} 0
hami_node_gpu_overview{node="n",device_uuid="DCU-a",device_index="0",device_cores="100",device_memory_limit="1024",device_type="DCU-K100_AI"} 0
`))
	}))
	defer server.Close()
	cs := NewClusterState(server.URL, nil)
	cs.SyncNow()
	if cs.DeviceExistsByIndexOnNode("n", 0) || cs.CheckMoveCapacity("ns", "pod", "n", []uint{0}) == nil {
		t.Error("gpu-0 names two devices")
	}
	if dev, ok := cs.GetDeviceInfoByIndexOnNode("n", 1); !ok || dev.ID != "GPU-b" {
		t.Errorf("gpu-1: got %+v", dev)
	}
}
