# HAMi GPU Descheduler

[![CI](https://github.com/Project-HAMi/gpu-descheduler/actions/workflows/ci.yml/badge.svg)](https://github.com/Project-HAMi/gpu-descheduler/actions/workflows/ci.yml)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/Project-HAMi/gpu-descheduler/badge)](https://scorecard.dev/viewer/?uri=github.com/Project-HAMi/gpu-descheduler)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

[English](README.md) | 中文

descheduler 用来在 [HAMi](https://github.com/Project-HAMi/HAMi) 集群里迁移 GPU Pod。你用 `HamiPodPlacement` 指定 Pod 去哪里。它可以驱逐旧 Pod，并把下一个匹配的 Pod 固定到你选的 GPU 上。

## 环境要求

| 组件 | 版本 |
|------|------|
| HAMi | v2.10.0 及以上。已在 v2.10.0 和 v2.11.1 上测试。 |
| Kubernetes | v1.24 及以上。v0.0.3 已在 v1.33 上测试，之前的版本已在 v1.24 和 v1.36 上测试。 |
| Helm | v3.8 及以上 |

## 安装

安装发布版本：

```bash
helm install gpu-descheduler oci://docker.io/projecthami/gpu-descheduler-webhook \
  --version 0.0.3-chart --namespace kube-system
```

chart 和镜像放在 Docker Hub 的同一个仓库，标签是 `<版本>-chart`。从 v0.0.3 开始，镜像用 cosign 签名并附带 SBOM，每个 GitHub release 都附有 chart 包和它的 cosign bundle。验证方法：

```bash
ID='^https://github.com/Project-HAMi/gpu-descheduler/\.github/workflows/release\.yml@refs/tags/v'
ISSUER=https://token.actions.githubusercontent.com

cosign verify docker.io/projecthami/gpu-descheduler-webhook:<tag> \
  --certificate-identity-regexp "$ID" --certificate-oidc-issuer "$ISSUER"

cosign verify-blob gpu-descheduler-webhook-<版本>-chart.tgz \
  --bundle gpu-descheduler-webhook-<版本>-chart.tgz.sigstore.json \
  --certificate-identity-regexp "$ID" --certificate-oidc-issuer "$ISSUER"
```

从源码安装。chart 需要用同一份源码构建的镜像，上一个发布版本不认识它的新参数：

```bash
./build-image.sh -t dev -r <registry> --push
helm install gpu-descheduler ./chart --namespace kube-system --create-namespace \
  --set image.registry=<registry> --set image.tag=dev
```

升级时使用 `--reset-then-reuse-values`（Helm 3.14 及以上）。如果之前设置过 `image.tag`，加上 `--set image.tag=` 以使用新 chart 的镜像。用 `--reuse-values` 时 Helm 会保留 0.0.3 的镜像标签，并缺少新的默认值。

所有资源都装在 `--namespace` 指定的命名空间里。chart 只运行一个副本，设置更多会报错，因为 webhook 从 leader 的内存里匹配 placement。

webhook 不需要 cert-manager。descheduler 自己生成 CA 和 Service 的证书，存在 `gpu-descheduler-webhook-cert` Secret 里，把 CA 写进它的 MutatingWebhookConfiguration，并在证书过期前 90 天续期。如果 Secret 被删除，正在运行的 Pod 会继续提供服务，但重启后的 Pod 在 Secret 重新存在之前不会就绪：用 `helm upgrade` 或 `kubectl create secret generic gpu-descheduler-webhook-cert -n <namespace>` 重新创建它，descheduler 会用新的 CA 填充它。如果要改用 cert-manager 签发的证书，设置 `certManager.enabled=true`，并把 `certManager.issuerName` 设为一个 ClusterIssuer。

检查是否运行：

```bash
kubectl get pods -n kube-system -l app=gpu-descheduler-webhook
```

卸载（包括 TLS Secret）：

```bash
NAMESPACE=kube-system RELEASE=gpu-descheduler ./chart/uninstall-gpu-descheduler.sh
```

CRD 属于这个 release，所以 `helm uninstall` 也会删除 CRD 和所有 placement。

0.0.2 把状态存在它所在节点的 `/etc/crdplacement` 里。之后的版本把状态记在 placement 的 status 里，升级后可以删掉这个目录。

0.0.3 及之前的版本用运行 kube-webhook-certgen 的 Job 把证书写到 `gpu-descheduler-webhook-tls` Secret。之后的版本不再使用它，升级后可以删掉。如果要退回 0.0.3，请用 `helm upgrade` 加 `--version 0.0.3-chart`，不要用 `helm rollback`：rollback 不会运行把旧 CA 写回 webhook 配置的 Job。

## 构建

用 `./build-image.sh` 构建镜像，`./build-image.sh -h` 查看参数。编译二进制需要 `go.mod` 里的 Go 版本。

镜像里只有静态二进制，基于 distroless，以 uid 65532 运行，没有 shell。

## 连接 HAMi

descheduler 从 HAMi 调度器的 metrics 读取 GPU 用量，通过 HAMi 调度器的 Service 找到它。如果 HAMi 用了别的名称或命名空间，在 chart 的 `args` 里设置：

| 参数 | 默认值 | 含义 |
|------|--------|------|
| `--scheduler-namespace` | `kube-system` | HAMi 调度器 Service 的命名空间 |
| `--scheduler-service` | `hami-scheduler` | HAMi 调度器 Service 的名称 |
| `--scheduler-port` | `9395` | HAMi 调度器容器的 metrics 端口 |
| `--sync-interval` | `1m` | 读取 GPU 用量的间隔 |

placement 和自动碎片整理需要 HAMi 默认的调度器名称 `hami-scheduler`。设备配置从 ConfigMap `<scheduler-service>-device` 读取，这是 HAMi chart 使用的名称。

## 使用

CRD 在 `chart/templates/crd/hamipodplacement.yaml`，chart 会自动安装。如果不使用 chart，可以自己安装 CRD。Helm 不会覆盖不是由它创建的 CRD：

```bash
kubectl apply -f chart/templates/crd/hamipodplacement.yaml
```

一个 placement 只给一个 Pod 用。这个 Pod 必须使用 `schedulerName: hami-scheduler`，并匹配 `podSelector`。多个 placement 匹配同一个 Pod 时，使用最早创建的那个。placement 的 status 和 Pod 上的注解 `hami.placement.com/placement-ref` 会记录它已被使用，所以重启后也不会再给别的 Pod 用。

如果 Pod 在同一请求的后续阶段被拒绝，比如被配额拒绝，placement 会在 90 秒后重新可用。如果创建 Pod 时目标 GPU 已不存在、不健康或被 cordon，会使用下一个匹配的 placement，没有则不使用。原因见客户端收到的警告；如果 placement 在此之前已失败，则见其 status。

placement 会覆盖 Pod 自带的 GPU 绑定，例如 `nvidia.com/use-gpuuuid`。原来的值保存在注解 `hami.placement.com/original-pin` 里，自动碎片整理不会移动这样的 Pod。

```yaml
apiVersion: scheduling.hami.placement.com/v1
kind: HamiPodPlacement
metadata:
  name: pin-gpu0
  namespace: default
spec:
  reqID: "pin-gpu0-001"          # 至少 5 个字符，每个命名空间内只用一次
  podSelector:
    matchLabels:
      app: my-job
  nodeName: gpu-node-1
  gpuDevices:
    - gpu-0
  evictPod: my-job-6cd5964877-zdb5z   # 可选，同一命名空间里的 Pod
  ttlSeconds: 600                # 可选，不设置则没有时限
```

```bash
kubectl get hamipodplacements -A
```

更多示例见 [deploy/yaml/pod-placement-demo.yaml](deploy/yaml/pod-placement-demo.yaml)。

### 驱逐

驱逐 `evictPod` 之前，控制器会检查目标 GPU。GPU 必须存在，并且放得下这个 Pod。如果节点上有两个厂商的 GPU，双方都使用的序号会被拒绝。否则 placement 失败，Pod 继续运行。对于 hami-core 模式的 NVIDIA GPU，检查遵循 HAMi 自己的规则；其他 GPU 只比较空闲显存和算力。

Pod 保留自己的终止宽限期。比 placement 更新的 Pod 不会被驱逐：它被视为替代 Pod，例如名称不变的 StatefulSet Pod。

如果驱逐被拒绝，比如被 PodDisruptionBudget 拒绝，placement 失败，不会重试驱逐。

被驱逐的 Job Pod 会计入 Job 的 `backoffLimit`，除非 Job 的 `podFailurePolicy` 忽略 `DisruptionTarget` 条件。

在 HAMi chart 中设置 `scheduler.gpuReservations.enabled=true` 后，控制器在驱逐 Pod 之前先让 HAMi 为新 Pod 预留目标 GPU，HAMi 无法预留时不驱逐。预留是一个 `GPUReservation`，在新 Pod 运行、放置失败或超过 `ttlSeconds` 的两倍（最多一小时）后结束。只有使用该 placement 的 Pod 才能使用预留，webhook 会给这个 Pod 加上标签 `hami.placement.com/placement-uid`。以下情况不预留：MIG、MPS、其他厂商的 GPU、`podSelector` 与被驱逐的 Pod 不匹配，或放置中的 GPU 数量与 Pod 使用的数量不同。没有预留时，新 Pod 调度之前，别的 Pod 可能先占用目标 GPU。

### 权限

能创建 `HamiPodPlacement` 的人可以让该命名空间里的任意 Pod 被驱逐，即使没有 `pods/eviction` 权限。

webhook 不检查调用者。能访问 8443 端口的客户端，只要知道 Pod 的标签，就可以用掉对应的 placement。如果你的 CNI 能识别 API server，请用 NetworkPolicy 限制这个端口。

### 过期

需要 0.0.3 之后的版本。设置 `ttlSeconds` 后，如果创建后这么久还没有 Pod 使用 placement，它会失败，原因是 `Expired`。如果它的 Pod 已存在但到时仍无法调度，descheduler 会移除它设置的 GPU 绑定，让 Pod 可以在任意 GPU 上运行；如果 Pod 自带绑定，则恢复原来的绑定。设置了 `evictPod` 时，旧 Pod 消失后重新计时。placement 会作为记录保留。

### 阶段

| 阶段 | 含义 |
|------|------|
| `EvictingOldPod` | 正在驱逐 `evictPod` 中的 Pod |
| `Pending` | 目标已检查，等待匹配的 Pod |
| `Matched` | 匹配的 Pod 已用这个 placement 创建 |
| `Completed` | 匹配的 Pod 正在目标 GPU 上运行。对于非 NVIDIA 的 GPU，只检查节点 |
| `Failed` | 出错了，例如 Pod 分到了别的 GPU，原因见 `message` |

## 自动碎片整理

需要 0.0.3 之后的版本。

GPU 显存总量够用时，Pod 仍可能一直 Pending，因为没有一张 GPU 单独放得下它。设置 `defrag.mode=DryRun` 后，descheduler 每分钟查找这样的 Pod，并报告它会把哪些 Pod 重启到同一节点的其他 GPU 上。它不会移动任何 Pod。

```bash
helm upgrade <release> <chart> --reset-then-reuse-values --set defrag.mode=DryRun   # Helm 3.14 及以上
kubectl -n kube-system port-forward deploy/gpu-descheduler-webhook 8083 &
curl -s localhost:8083/api/v1/defrag/plans
```

默认只有带 `hami.io/defrag-opt-in: "true"` 标签的 Pod 才会被考虑重启，可用 `defrag.podSelector` 修改。请只在能够容忍重启的工作负载的 Pod 模板中设置它。对于 Job，每次重启的计数方式见[驱逐](#驱逐)。如果替代 Pod 可能无法启动，Pod 会留在原处：命名空间有 GPU 配额或配额已超出，节点的 CPU 或内存少于其 Pod 请求的量，StatefulSet 中序号更小的 Pod 未就绪或更新尚未完成，或者 Job 没有设置 `completions`、设置了 `backoffLimitPerIndex` 或已没有重试次数。其他限制见 [chart/values.yaml](chart/values.yaml) 中的 `defrag`。

有计划的 Pod 会收到 `DefragPlanned` 事件。`unplanned` 列出没有计划的 Pod。规划器无法判断的 Pod 两处都不会列出，例如使用 PersistentVolumeClaim、host port 或必需 Pod 亲和性的 Pod，以及命名空间设有 GPU 配额的 Pod。

| 指标 | 含义 |
|------|------|
| `hami_descheduler_defrag_blocked_pods` | 上次运行时被阻塞的 Pod 数，运行失败或自动碎片整理关闭时为 NaN |
| `hami_descheduler_defrag_plans_total{result}` | `planned`：新的或变化的计划，`unplanned`：新出现的无计划 Pod，`error`：失败的运行 |

### 移动 Pod

设置 `defrag.mode=Execute` 后，descheduler 还会重启这些 Pod。它为一个 Pod 创建 `HamiPodPlacement`，等替代 Pod 在新 GPU 上运行后重新规划，因此包含多次移动的计划在每次移动前都会重新检查。被移动的 Pod 会收到 `Descheduled` 事件。

在 HAMi chart 中设置 `scheduler.gpuReservations.enabled=true` 后，从第一次驱逐之前起，腾出的 GPU 就为被阻塞的 Pod 预留，HAMi 无法预留时不移动任何 Pod。否则，其他 Pod 可能在被阻塞的 Pod 之前占用它。HAMi 默认的 `spread` 策略会增加这种可能，`binpack` 则会降低。可以用注解 `hami.io/gpu-scheduler-policy: binpack` 为单个 Pod 设置，或在 HAMi chart 中用 `scheduler.defaultSchedulerPolicy.gpuSchedulerPolicy=binpack` 为整个集群设置。如果移动失败，或者移动 `maxMovesPerPlan` 次后 Pod 仍被阻塞，被阻塞的 Pod 会收到 `DefragAborted` 事件，在 `cooldown` 过去之前不再为它移动 Pod。Pod 不会被移回原处。

要停止，请把模式设为 `Disabled`。正在进行的移动仍会完成或过期。请在那之后再删除 placement，因为当替代 Pod 放不下时，descheduler 需要它来移除 GPU 绑定：

```bash
kubectl delete hamipodplacements -A -l hami.io/defrag-plan
```

`hami_descheduler_pods_evicted_total{result,trigger}` 统计驱逐次数，`result` 为 `evicted` 或 `refused`，`trigger` 为 `manual` 或 `defrag`。

## 调试

descheduler 在 8083 端口提供状态。它不要求凭证，所以只能通过 `kubectl port-forward` 访问：

```bash
kubectl -n kube-system port-forward deploy/gpu-descheduler-webhook 8083 &
curl -s localhost:8083/api/v1/cluster-info   # 节点和 GPU
curl -s localhost:8083/api/v1/placements     # 等待 Pod 的 placement
```

其他端口：webhook 8443，metrics 8080，健康检查 8081。
