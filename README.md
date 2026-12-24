# HAMi GPU Descheduler

[![CI](https://github.com/Project-HAMi/gpu-descheduler/actions/workflows/ci.yml/badge.svg)](https://github.com/Project-HAMi/gpu-descheduler/actions/workflows/ci.yml)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/Project-HAMi/gpu-descheduler/badge)](https://scorecard.dev/viewer/?uri=github.com/Project-HAMi/gpu-descheduler)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

English | [中文](README_CN.md)

The descheduler moves GPU Pods on [HAMi](https://github.com/Project-HAMi/HAMi) clusters. You tell it where a Pod should go with a `HamiPodPlacement`. It can evict the old Pod, and it pins the next matching Pod to the GPUs you chose.

## Requirements

| Component | Version |
|-----------|---------|
| HAMi | v2.10.0 or later. Tested with v2.10.0 and v2.11.1. |
| Kubernetes | v1.24 or later. v0.0.3 is tested with v1.33, earlier releases with v1.24 and v1.36. |
| Helm | v3.8 or later |

## Install

Install a release:

```bash
helm install gpu-descheduler oci://docker.io/projecthami/gpu-descheduler-webhook \
  --version 0.0.3-chart --namespace kube-system
```

The chart lives next to the image on Docker Hub, tagged `<version>-chart`. Since v0.0.3, images are signed with cosign and ship an SBOM, and each GitHub release carries the chart package and its cosign bundle. To verify them:

```bash
ID='^https://github.com/Project-HAMi/gpu-descheduler/\.github/workflows/release\.yml@refs/tags/v'
ISSUER=https://token.actions.githubusercontent.com

cosign verify docker.io/projecthami/gpu-descheduler-webhook:<tag> \
  --certificate-identity-regexp "$ID" --certificate-oidc-issuer "$ISSUER"

cosign verify-blob gpu-descheduler-webhook-<version>-chart.tgz \
  --bundle gpu-descheduler-webhook-<version>-chart.tgz.sigstore.json \
  --certificate-identity-regexp "$ID" --certificate-oidc-issuer "$ISSUER"
```

Install from source. The chart needs an image built from the same source, the last release does not know its new flags:

```bash
./build-image.sh -t dev -r <registry> --push
helm install gpu-descheduler ./chart --namespace kube-system --create-namespace \
  --set image.registry=<registry> --set image.tag=dev
```

Upgrade with `--reset-then-reuse-values` (Helm 3.14 or later). If you set `image.tag` before, add `--set image.tag=` to get the image of the new chart. With `--reuse-values` Helm keeps the image tag of 0.0.3 and leaves out new defaults.

Everything goes into the namespace you pass with `--namespace`. The chart runs one replica and refuses more, because the webhook matches placements from the leader's memory.

The webhook needs no cert-manager. The descheduler creates a CA and a certificate for its Service, keeps them in the `gpu-descheduler-webhook-cert` Secret, adds the CA to its MutatingWebhookConfiguration, and renews the certificate 90 days before it expires. If the Secret is deleted, running Pods keep serving, but a restarted Pod stays not ready until the Secret exists again: recreate it with `helm upgrade` or `kubectl create secret generic gpu-descheduler-webhook-cert -n <namespace>`, and the descheduler fills it with a new CA. To take the certificate from cert-manager instead, set `certManager.enabled=true` and `certManager.issuerName` to a ClusterIssuer.

Check that it runs:

```bash
kubectl get pods -n kube-system -l app=gpu-descheduler-webhook
```

To remove it, including the TLS Secret:

```bash
NAMESPACE=kube-system RELEASE=gpu-descheduler ./chart/uninstall-gpu-descheduler.sh
```

The CRD belongs to the release, so `helm uninstall` also deletes it and every placement.

0.0.2 kept its state in `/etc/crdplacement` on the node it ran on. Later versions keep it in the placement status, so you can delete that directory after upgrading.

Up to 0.0.3, Jobs running kube-webhook-certgen wrote the certificate to the `gpu-descheduler-webhook-tls` Secret. Later versions do not use it, so you can delete it after upgrading. To go back to 0.0.3, run `helm upgrade` with `--version 0.0.3-chart` rather than `helm rollback`, which skips the Jobs that put the old CA back into the webhook configuration.

## Build

Build the image with `./build-image.sh`. Run `./build-image.sh -h` for options. Building the binary needs the Go version from `go.mod`.

The image holds only the static binary, on distroless, and runs as uid 65532. It has no shell.

## Connecting to HAMi

The descheduler reads GPU usage from the HAMi scheduler metrics. It finds them through the HAMi scheduler Service. If HAMi runs under another name or namespace, set these in the chart `args`:

| Flag | Default | Meaning |
|------|---------|---------|
| `--scheduler-namespace` | `kube-system` | Namespace of the HAMi scheduler Service |
| `--scheduler-service` | `hami-scheduler` | Name of the HAMi scheduler Service |
| `--scheduler-port` | `9395` | Metrics port of the HAMi scheduler container |
| `--sync-interval` | `1m` | How often GPU usage is read |

Placements and auto-defrag need HAMi's default scheduler name `hami-scheduler`. The device config is read from the ConfigMap `<scheduler-service>-device`, as HAMi's chart names it.

## Usage

The CRD is in `chart/templates/crd/hamipodplacement.yaml`. The chart installs it. To use the CRD without the chart, apply it yourself. Helm refuses to install over a CRD it did not create:

```bash
kubectl apply -f chart/templates/crd/hamipodplacement.yaml
```

A placement is used by one Pod. That Pod must use `schedulerName: hami-scheduler` and match `podSelector`. When several placements match a Pod, the oldest one is used. The placement status and the annotation `hami.placement.com/placement-ref` on the Pod record the use, so a restart does not offer the placement again.

If the Pod is refused later in the same request, for example by a quota, the placement is offered again after 90 seconds. If the target GPU is gone, unhealthy or cordoned when the Pod is created, the next matching placement is used, or none. The reason is in a warning to the client or, if the placement failed before, in its status.

A placement overrides a GPU pin that the Pod already has, such as `nvidia.com/use-gpuuuid`. The old value is kept in the annotation `hami.placement.com/original-pin`, and automatic defragmentation does not move such a Pod.

```yaml
apiVersion: scheduling.hami.placement.com/v1
kind: HamiPodPlacement
metadata:
  name: pin-gpu0
  namespace: default
spec:
  reqID: "pin-gpu0-001"          # at least 5 characters, used once per namespace
  podSelector:
    matchLabels:
      app: my-job
  nodeName: gpu-node-1
  gpuDevices:
    - gpu-0
  evictPod: my-job-6cd5964877-zdb5z   # optional, Pod in the same namespace
  ttlSeconds: 600                # optional, no limit without it
```

```bash
kubectl get hamipodplacements -A
```

More examples are in [deploy/yaml/pod-placement-demo.yaml](deploy/yaml/pod-placement-demo.yaml).

### Eviction

Before it evicts `evictPod`, the controller checks the target GPUs. They must exist and have room for the Pod. On a node with GPUs of two vendors, an index that both use is refused. If not, the placement fails and the Pod keeps running. For NVIDIA GPUs in hami-core mode the check follows HAMi's own rules, for others it compares free memory and cores.

The Pod keeps its own termination grace period. A Pod that is newer than the placement is never evicted: it is taken for the replacement, for example of a StatefulSet Pod that keeps its name.

If the eviction is refused, for example by a PodDisruptionBudget, the placement fails and the eviction is not retried.

An evicted Job Pod counts against the Job's `backoffLimit`, unless the Job's `podFailurePolicy` ignores the `DisruptionTarget` condition.

With `scheduler.gpuReservations.enabled=true` in the HAMi chart the controller has HAMi hold the target GPUs for the replacement before it evicts the Pod, and does not evict it when HAMi cannot. The hold is a `GPUReservation` that ends when the replacement runs, the placement fails or after twice `ttlSeconds`, an hour at most. Only the Pod that gets the placement can use it, the webhook gives that Pod the label `hami.placement.com/placement-uid`. There is none for MIG and MPS, for GPUs of other vendors, when `podSelector` does not match the evicted Pod, or when the number of GPUs in the placement is not the number the Pod uses. Without it another Pod can take the target before the replacement is scheduled.

### Permissions

Who may create a `HamiPodPlacement` can have any Pod in that namespace evicted, also without a right on `pods/eviction`.

The webhook does not check who calls it. A client that reaches port 8443 can use up a placement if it knows the labels of its Pod. Where your CNI can tell the API server apart, limit the port with a NetworkPolicy.

### Expiry

Needs a version after 0.0.3. With `ttlSeconds` a placement fails with the reason `Expired` when no Pod used it that long after its creation. If its Pod exists but could not be scheduled by then, the descheduler removes the GPU pin it set, so the Pod can run on any GPU, or on those of its own pin if it had one. With `evictPod` the time starts again once the old Pod is gone. The placement stays as a record.

### Phases

| Phase | Meaning |
|-------|---------|
| `EvictingOldPod` | Evicting the Pod in `evictPod` |
| `Pending` | Target checked, waiting for a matching Pod |
| `Matched` | A matching Pod was created with this placement |
| `Completed` | The matching Pod is running on the target GPU. For GPUs other than NVIDIA only the node is checked |
| `Failed` | Something went wrong, for example the Pod got another GPU. See `message`. |

## Auto-defrag

Needs a version after 0.0.3.

A Pod can stay Pending although enough GPU memory is free, because no single GPU has room for it. With `defrag.mode=DryRun` the descheduler looks for such Pods every minute and reports which Pods it would restart on another GPU of the same node. It moves nothing.

```bash
helm upgrade <release> <chart> --reset-then-reuse-values --set defrag.mode=DryRun   # Helm 3.14 or later
kubectl -n kube-system port-forward deploy/gpu-descheduler-webhook 8083 &
curl -s localhost:8083/api/v1/defrag/plans
```

By default only Pods with the label `hami.io/defrag-opt-in: "true"` are considered for a restart, `defrag.podSelector` changes that. Set it in the Pod template of workloads that tolerate a restart. For a Job each restart counts as described under [Eviction](#eviction). A Pod stays where it is when its replacement might not come up: in a namespace with a GPU quota or an exceeded quota, on a node that has less CPU or memory than its Pods request, in a StatefulSet with a lower ordinal that is not ready or an update that is not rolled out, or in a Job without `completions`, with `backoffLimitPerIndex` or without retries left. The other limits are under `defrag` in [chart/values.yaml](chart/values.yaml).

A blocked Pod with a plan gets a `DefragPlanned` event. `unplanned` lists the blocked Pods without one. Blocked Pods the planner cannot judge are in neither list, for example with a PersistentVolumeClaim, host ports, required Pod affinity or a GPU quota in their namespace.

| Metric | Meaning |
|--------|---------|
| `hami_descheduler_defrag_blocked_pods` | Blocked Pods in the last run, NaN if it failed or auto-defrag is off |
| `hami_descheduler_defrag_plans_total{result}` | `planned`: new or changed plans, `unplanned`: Pods that newly have none, `error`: failed runs |

### Moving Pods

With `defrag.mode=Execute` the descheduler also restarts the Pods. It creates a `HamiPodPlacement` for one Pod, waits until the replacement runs on its new GPU and then plans again, so that a plan of several moves is checked before each of them. The Pod gets a `Descheduled` event.

With `scheduler.gpuReservations.enabled=true` in the HAMi chart the freed GPU is held for the blocked Pod from before the first eviction, and a plan that HAMi cannot hold it for moves nothing. Otherwise another Pod can take the GPU before the blocked Pod does. HAMi's default `spread` policy makes that more likely, `binpack` less. Set it per Pod with the annotation `hami.io/gpu-scheduler-policy: binpack`, or for the cluster with `scheduler.defaultSchedulerPolicy.gpuSchedulerPolicy=binpack` in the HAMi chart. After a failed move, or when the Pod is still blocked after `maxMovesPerPlan` moves, the blocked Pod gets a `DefragAborted` event and no Pod is moved for it until `cooldown` has passed. A Pod is never moved back.

To stop, set the mode to `Disabled`. A move that is running still finishes or expires. Delete its placement only after that, because the descheduler needs it to take the GPU pin off a replacement that does not fit:

```bash
kubectl delete hamipodplacements -A -l hami.io/defrag-plan
```

`hami_descheduler_pods_evicted_total{result,trigger}` counts the evictions, `result` is `evicted` or `refused` and `trigger` is `manual` or `defrag`.

## Debugging

The descheduler serves its state on port 8083, for `kubectl port-forward` only, because it asks for no credentials:

```bash
kubectl -n kube-system port-forward deploy/gpu-descheduler-webhook 8083 &
curl -s localhost:8083/api/v1/cluster-info   # nodes and GPUs
curl -s localhost:8083/api/v1/placements     # placements that wait for a Pod
```

Other ports: webhook 8443, metrics 8080, health probes 8081.
