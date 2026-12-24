# HAMi GPU Descheduler

[![CI](https://github.com/Project-HAMi/gpu-descheduler/actions/workflows/ci.yml/badge.svg)](https://github.com/Project-HAMi/gpu-descheduler/actions/workflows/ci.yml)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/Project-HAMi/gpu-descheduler/badge)](https://scorecard.dev/viewer/?uri=github.com/Project-HAMi/gpu-descheduler)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

English | [中文](README_CN.md)

Moves GPU Pods on [HAMi](https://github.com/Project-HAMi/HAMi) clusters. You choose the Pod and the GPU, or it finds Pods to move by itself.

## How it works

```mermaid
flowchart TB
  user([You]) -->|HamiPodPlacement| ctl
  subgraph GPU Descheduler
    defrag[Auto-defrag] -->|HamiPodPlacement| ctl[Controller]
    hook[Webhook]
  end
  ctl -->|1. hold the GPU| hami[HAMi scheduler]
  ctl -->|2. evict| old[Old Pod]
  old -.->|3. workload creates| new[New Pod]
  hook -->|4. pin to the GPU| new
  new -->|5. schedule| hami
  hami -->|6. run| gpu[(Target GPU)]
```

Step 1 is optional. It needs a HAMi version after v2.11.1 with `scheduler.gpuReservations.enabled=true`. Without it, another Pod can take the GPU during the move.

## Requirements

- HAMi v2.10.0 or later
- Kubernetes v1.24 or later
- Helm v3.8 or later

## Install

```bash
helm install gpu-descheduler oci://docker.io/projecthami/gpu-descheduler-webhook \
  --version 0.0.3-chart --namespace kube-system
kubectl get pods -n kube-system -l app=gpu-descheduler-webhook
```

## Move a Pod

```yaml
apiVersion: scheduling.hami.placement.com/v1
kind: HamiPodPlacement
metadata:
  name: pin-gpu0
  namespace: default
spec:
  reqID: "pin-gpu0-001"               # at least 5 characters, use it only once
  podSelector:
    matchLabels:
      app: my-job
  nodeName: gpu-node-1
  gpuDevices:
    - gpu-0
  evictPod: my-job-6cd5964877-zdb5z   # optional, the Pod to evict
  ttlSeconds: 600                     # optional, time limit
```

The new Pod must use `schedulerName: hami-scheduler` and match `podSelector`. More examples: [pod-placement-demo.yaml](deploy/yaml/pod-placement-demo.yaml).

```bash
kubectl get hamipodplacements -A
```

| Phase | Meaning |
|-------|---------|
| `EvictingOldPod` | The old Pod is leaving |
| `Pending` | Waiting for the new Pod |
| `Matched` | The new Pod exists |
| `Completed` | The new Pod runs on the target GPU |
| `Failed` | See `message` |

Anyone who can create a `HamiPodPlacement` can evict Pods in that namespace.

## Auto-defrag

Needs a version after 0.0.3.

Sometimes a Pod stays Pending because the free GPU memory is split over many GPUs. Auto-defrag moves small Pods to another GPU of the same node to make room.

| `defrag.mode` | What it does |
|---------------|--------------|
| `Disabled` | Nothing (default) |
| `DryRun` | Shows the plan, moves nothing |
| `Execute` | Moves Pods, one at a time |

Only Pods with the label `hami.io/defrag-opt-in: "true"` are moved. A move restarts the Pod.

```bash
helm upgrade <release> <chart> --reset-then-reuse-values --set defrag.mode=DryRun
kubectl -n kube-system port-forward deploy/gpu-descheduler-webhook 8083 &
curl -s localhost:8083/api/v1/defrag/plans
```

## Debug

With the same port-forward:

```bash
curl -s localhost:8083/api/v1/cluster-info   # nodes and GPUs
curl -s localhost:8083/api/v1/placements     # placements that wait for a Pod
```

More: [docs/details.md](docs/details.md) (upgrade, certificates, flags, limits, metrics).
