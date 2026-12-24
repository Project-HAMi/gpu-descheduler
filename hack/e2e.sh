#!/usr/bin/env bash
# End-to-end test of auto-defrag on kind with HAMi and three mock GPUs of 40 GiB.
# Needs docker, kind, kubectl, helm and jq. Usage: hack/e2e.sh <image:tag>
set -euo pipefail
cd "$(dirname "$0")/.."

IMAGE=$1
CLUSTER=gpu-descheduler-e2e
KUBECONFIG=$(mktemp)
export KUBECONFIG

finish() {
  status=$?
  if [ $status != 0 ]; then
    kubectl get pods,hamipodplacements -A -o wide || true
    kubectl get events --sort-by=.lastTimestamp | tail -40 || true
    kubectl -n gd logs deploy/gpu-descheduler-webhook --tail=100 || true
    kubectl -n kube-system logs ds/hami-device-plugin -c device-plugin --tail=30 || true
  fi
  kind delete cluster --name $CLUSTER
  rm -rf "$KUBECONFIG" "${HAMI:-}"
  exit $status
}

step() { echo "=== $* (${SECONDS}s)"; }

# until_true <seconds> <command>: waits for the command to succeed.
until_true() {
  local end=$((SECONDS + $1))
  shift
  until "$@"; do
    [ $SECONDS -lt $end ] || { echo "timed out: $*"; return 1; }
    sleep 1
  done
}

check() { "$@" || { echo "failed: $*"; return 1; }; }

descheduler() { # <mode>
  helm upgrade --install gd chart -n gd --create-namespace --wait --timeout 120s \
    --set image.registry="" --set image.repository="${IMAGE%:*}" --set image.tag="${IMAGE##*:}" \
    --set defrag.mode="$1" --set defrag.interval=3s --set defrag.minPending=3s --set defrag.minPodAge=3s >/dev/null
}

# pod_spec <MiB> [seconds it takes to stop]
pod_spec() {
  echo "{terminationGracePeriodSeconds: ${2:-0}, containers: [{name: app, image: registry.k8s.io/pause:3.10,
    ${2:+lifecycle: {preStop: {sleep: {seconds: $2\}\}\},}
    env: [{name: CUDA_DISABLE_CONTROL, value: 'true'}], resources: {limits: {nvidia.com/gpu: 1, nvidia.com/gpumem: $1}}}]}"
}

deployment() { # <name> <MiB> <opt in> [seconds it takes to stop]
  kubectl apply -f - <<YAML
{apiVersion: apps/v1, kind: Deployment, metadata: {name: $1}, spec: {selector: {matchLabels: {app: $1}},
  template: {metadata: {labels: {app: $1, hami.io/defrag-opt-in: "$3"}}, spec: $(pod_spec "$2" "${4:-}")}}}
YAML
  kubectl rollout status "deploy/$1" --timeout=120s
}

pod() { # <name> <MiB>
  kubectl apply -f - <<YAML
{apiVersion: v1, kind: Pod, metadata: {name: $1}, spec: $(pod_spec "$2")}
YAML
}

# Free memory after this: 28, 16 and 16 GiB, so 30 GiB fit on no GPU.
fragment() { # [seconds small takes to stop]
  deployment big-1 24576 false
  deployment big-2 24576 false
  deployment small 12288 true "${1:-}"
}

clean() {
  kubectl delete pods,deploy,hamipodplacements --all
  kubectl wait pods --all --for=delete --timeout=60s
}

planned() { kubectl get events --field-selector "reason=DefragPlanned,involvedObject.name=$1" -o name | grep -q .; }
unplanned() { # the running descheduler found a blocked Pod without a plan
  local newest
  newest=$(kubectl -n gd get pods --sort-by=.metadata.creationTimestamp -o name | tail -1 | cut -d/ -f2)
  kubectl get --raw "/api/v1/namespaces/gd/pods/$newest:8080/proxy/metrics" | grep -q 'defrag_plans_total{result="unplanned"} 1'
}
placements() { kubectl get hamipodplacements -A -o json | jq '.items | length'; }
phase() { kubectl get hamipodplacements -o jsonpath='{.items[*].status.phase}'; }
in_phase() { [ "$(phase)" = "$1" ]; }
pin='.metadata.annotations.nvidia\.com/use-gpuuuid'
small() { kubectl get pods -l app=small -o "jsonpath={.items[*]$1}"; }
leaving() { [ -n "$(small .metadata.deletionTimestamp)" ]; }
gpu() { kubectl get pods "$@" -o json | jq -r '(.items[0] // .).metadata.annotations["hami.io/vgpu-devices-allocated"] | split(",")[0]'; }

trap finish EXIT
step "Install HAMi and the mock GPUs"
kind create cluster --name $CLUSTER --wait 120s \
  --image kindest/node:v1.37.0@sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5
kind load docker-image "$IMAGE" --name $CLUSTER
helm install nvml-mock oci://ghcr.io/nvidia/k8s-test-infra/chart/nvml-mock --version 0.10.0 \
  -n nvml-mock --create-namespace --set gpu.profile=a100 --set gpu.count=3 --wait --timeout 180s >/dev/null
# The Pods only sleep, so they get no device nodes.
helm install hami hami --repo https://project-hami.github.io/HAMi/ --version 2.11.1 \
  -n kube-system --set devicePlugin.nvidiaDriverRoot=/var/lib/nvml-mock/driver \
  --set devicePlugin.nvidiaNodeSelector.gpu=null --set devicePlugin.passDeviceSpecsEnabled=false \
  --wait --timeout 300s >/dev/null
kubectl wait node --all --for=jsonpath='{.status.allocatable.nvidia\.com/gpu}'=30 --timeout=120s

step "Dry run reports the move and does nothing"
descheduler DryRun
fragment
old=$(small .metadata.uid)
from=$(gpu -l app=small)
pod train 30720
until_true 90 planned train
check [ "$(small .metadata.uid)" = "$old" ]
check [ "$(placements)" = 0 ]

step "A PodDisruptionBudget keeps the Pod in place"
kubectl create pdb small --selector=app=small --max-unavailable=0
descheduler Execute
until_true 90 unplanned
sleep 10
check [ "$(small .metadata.uid)" = "$old" ]
check [ "$(placements)" = 0 ]

step "Execute moves the Pod and the blocked Pod runs"
kubectl delete pdb small
kubectl wait pod/train --for=condition=Ready --timeout=120s
until_true 60 in_phase Completed
check [ "$(gpu train)" = "$from" ]
check [ "$(gpu -l app=small)" != "$from" ]
check [ "$(small .metadata.uid)" != "$old" ]

step "A replacement that cannot be scheduled loses its GPU pin"
clean
fragment
kubectl rollout pause deploy/small
kubectl patch "$(kubectl get rs -l app=small -o name)" --type=merge -p '{"spec":{"template":{"spec":{"nodeSelector":{"no":"node"}}}}}'
pod train-2 30720
kubectl wait pod/train-2 --for=condition=Ready --timeout=120s
until_true 60 in_phase Matched
check [ -n "$(small "$pin")" ]
kubectl patch "$(kubectl get hamipodplacements -o name)" --type=merge -p '{"spec":{"ttlSeconds":5}}'
until_true 60 in_phase Failed
check [ -z "$(small "$pin")" ]
check [ "$(small .status.phase)" = Pending ]

step "Other Pods do not take the GPUs during a move"
clean
# No HAMi release has GPUReservations yet. Install the first one that has them
# above, with them enabled, and drop this build.
HAMI=$(mktemp -d)
git -C "$HAMI" init -q
git -C "$HAMI" fetch -q --depth 1 https://github.com/Project-HAMi/HAMi.git 503b7e4acc39718ba5a5240a998f05583b6657d2
git -C "$HAMI" checkout -q FETCH_HEAD
docker build -q -t projecthami/hami:e2e -f - "$HAMI" <<'DOCKERFILE'
FROM golang:1.27.5-bookworm@sha256:d4287285014a0f2664e06158c254c19ac707abbdc2120e66cf6a5b6b6d29ed8f AS build
WORKDIR /src
COPY . .
RUN go build -buildvcs=false -o /out/scheduler ./cmd/scheduler && \
  go build -buildvcs=false -o /out/nvidia-device-plugin ./cmd/device-plugin/nvidia
FROM projecthami/hami:v2.11.1@sha256:b38b7dcb9d6009ff9aa737d23f4a7d5214adc76799c89e365d8b9970f3276093
COPY --from=build /out /k8s-vgpu/bin
DOCKERFILE
kind load docker-image projecthami/hami:e2e --name $CLUSTER
helm upgrade hami "$HAMI/charts/hami" -n kube-system --reset-then-reuse-values --wait --timeout 300s \
  --set scheduler.gpuReservations.enabled=true --set global.imageTag=e2e >/dev/null
fragment 8
old=$(small .metadata.uid)
from=$(gpu -l app=small)
pod train-3 30720
until_true 90 leaving
pod thief-1 28000 # fits only the GPU that small leaves
pod thief-2 14000 # two of these fit only with the GPU that small moves to
pod thief-3 14000
kubectl wait pod/train-3 --for=condition=Ready --timeout=120s
until_true 60 in_phase Completed
check [ "$(gpu train-3)" = "$from" ]
check [ "$(gpu -l app=small)" != "$from" ]
check [ "$(small .metadata.uid)" != "$old" ]
step "Passed"
