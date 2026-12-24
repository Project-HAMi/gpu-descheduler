# HAMi GPU Descheduler

[![CI](https://github.com/Project-HAMi/gpu-descheduler/actions/workflows/ci.yml/badge.svg)](https://github.com/Project-HAMi/gpu-descheduler/actions/workflows/ci.yml)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/Project-HAMi/gpu-descheduler/badge)](https://scorecard.dev/viewer/?uri=github.com/Project-HAMi/gpu-descheduler)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

[English](README.md) | 中文

在 [HAMi](https://github.com/Project-HAMi/HAMi) 集群里迁移 GPU Pod。你可以指定 Pod 和 GPU，也可以让它自己找要迁移的 Pod。

## 工作原理

```mermaid
flowchart TB
  user([用户]) -->|HamiPodPlacement| ctl
  subgraph GPU Descheduler
    defrag[自动碎片整理] -->|HamiPodPlacement| ctl[控制器]
    hook[Webhook]
  end
  ctl -->|1. 预留 GPU| hami[HAMi 调度器]
  ctl -->|2. 驱逐| old[旧 Pod]
  old -.->|3. 工作负载创建| new[新 Pod]
  hook -->|4. 固定到 GPU| new
  new -->|5. 调度| hami
  hami -->|6. 运行| gpu[(目标 GPU)]
```

第 1 步是可选的，需要 v2.11.1 之后的 HAMi，并设置 `scheduler.gpuReservations.enabled=true`。没有它，迁移期间别的 Pod 可能占用这张 GPU。

## 环境要求

- HAMi v2.10.0 及以上
- Kubernetes v1.24 及以上
- Helm v3.8 及以上

## 安装

```bash
helm install gpu-descheduler oci://docker.io/projecthami/gpu-descheduler-webhook \
  --version 0.0.3-chart --namespace kube-system
kubectl get pods -n kube-system -l app=gpu-descheduler-webhook
```

## 迁移 Pod

```yaml
apiVersion: scheduling.hami.placement.com/v1
kind: HamiPodPlacement
metadata:
  name: pin-gpu0
  namespace: default
spec:
  reqID: "pin-gpu0-001"               # 至少 5 个字符，只能用一次
  podSelector:
    matchLabels:
      app: my-job
  nodeName: gpu-node-1
  gpuDevices:
    - gpu-0
  evictPod: my-job-6cd5964877-zdb5z   # 可选，要驱逐的 Pod
  ttlSeconds: 600                     # 可选，时限
```

新 Pod 必须使用 `schedulerName: hami-scheduler`，并匹配 `podSelector`。更多示例：[pod-placement-demo.yaml](deploy/yaml/pod-placement-demo.yaml)。

```bash
kubectl get hamipodplacements -A
```

| 阶段 | 含义 |
|------|------|
| `EvictingOldPod` | 旧 Pod 正在退出 |
| `Pending` | 等待新 Pod |
| `Matched` | 新 Pod 已创建 |
| `Completed` | 新 Pod 正在目标 GPU 上运行 |
| `Failed` | 原因见 `message` |

能创建 `HamiPodPlacement` 的人可以驱逐该命名空间里的 Pod。

## 自动碎片整理

需要 0.0.3 之后的版本。

有时空闲显存分散在多张 GPU 上，Pod 会一直 Pending。自动碎片整理把小的 Pod 移到同一节点的其他 GPU 上，腾出空间。

| `defrag.mode` | 作用 |
|---------------|------|
| `Disabled` | 不做任何事（默认） |
| `DryRun` | 只显示计划，不迁移 |
| `Execute` | 迁移 Pod，一次一个 |

只迁移带 `hami.io/defrag-opt-in: "true"` 标签的 Pod。迁移会重启 Pod。

```bash
helm upgrade <release> <chart> --reset-then-reuse-values --set defrag.mode=DryRun
kubectl -n kube-system port-forward deploy/gpu-descheduler-webhook 8083 &
curl -s localhost:8083/api/v1/defrag/plans
```

## 调试

使用同一个 port-forward：

```bash
curl -s localhost:8083/api/v1/cluster-info   # 节点和 GPU
curl -s localhost:8083/api/v1/placements     # 等待 Pod 的 placement
```

更多内容：[docs/details_CN.md](docs/details_CN.md)（升级、证书、参数、限制、指标）。
