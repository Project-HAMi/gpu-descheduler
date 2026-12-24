package clusterstate

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestFailedSyncIsRetriedBeforeTheInterval(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer server.Close()
	cs := NewClusterState(server.URL, nil)
	cs.retryInterval = 10 * time.Millisecond
	go cs.StartSync(time.Hour)
	defer cs.Stop()
	for deadline := time.Now().Add(5 * time.Second); !cs.IsReady(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("not ready after %d calls", calls.Load())
		}
	}
	time.Sleep(100 * time.Millisecond)
	if got := calls.Load(); got != 2 {
		t.Fatalf("%d calls, want none before the interval after a success", got)
	}
}
