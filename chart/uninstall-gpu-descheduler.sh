#!/bin/bash
# ============================================
# GPU Descheduler Webhook Uninstall Script
# Cleans up all related resources, supports re-deployment
#
# Usage: NAMESPACE=<namespace> RELEASE=<release> ./uninstall-gpu-descheduler.sh
# Defaults: NAMESPACE=kube-system, RELEASE=gpu-descheduler
# Also set FULLNAME when the release uses fullnameOverride, and CERT_SECRET when
# it uses certManager.secretName.
# ============================================

set -e

NAMESPACE="${NAMESPACE:-kube-system}"
RELEASE="${RELEASE:-gpu-descheduler}"
FULLNAME="${FULLNAME:-gpu-descheduler-webhook}"
CERT_SECRET="${CERT_SECRET:-gpu-descheduler-webhook-tls}"

echo "=============================================="
echo "GPU Descheduler Webhook Uninstall Tool"
echo "=============================================="
echo ""

# The CRD is shared by the whole cluster. Deleting it deletes every placement.
CRD=hamipodplacements.scheduling.hami.placement.com
OWNER=$(kubectl get crd "$CRD" --ignore-not-found \
    -o jsonpath='{.metadata.annotations.meta\.helm\.sh/release-namespace}/{.metadata.annotations.meta\.helm\.sh/release-name}')
case "$OWNER" in
"" | / | "$NAMESPACE/$RELEASE") ;;
*)
    echo "The CRD belongs to the release ${OWNER#*/} in namespace ${OWNER%/*}. Nothing was deleted. Run:"
    echo "   NAMESPACE=${OWNER%/*} RELEASE=${OWNER#*/} $0"
    exit 1
    ;;
esac

# Step 1: Uninstall Helm Release
echo "Step 1: Uninstalling Helm Release..."
if helm status "$RELEASE" -n "$NAMESPACE" >/dev/null 2>&1; then
    helm uninstall "$RELEASE" -n "$NAMESPACE" --wait
    echo "   Helm Release uninstalled"
else
    echo "   Helm Release not found (skipped)"
fi

# Step 2: Delete the TLS Secrets: -cert is the descheduler's own, -tls the
# one of cert-manager or of the certgen Jobs in 0.0.3 and earlier.
echo ""
echo "Step 2: Deleting TLS Secrets..."
kubectl delete secret -n "$NAMESPACE" --ignore-not-found \
    "$FULLNAME-cert" gpu-descheduler-webhook-tls "$CERT_SECRET"

# Step 3: Delete CRD
echo ""
echo "Step 3: Deleting CRD..."
if kubectl get crd "$CRD" >/dev/null 2>&1; then
    kubectl delete crd "$CRD"
    echo "   CRD deleted"
else
    echo "   CRD not found (skipped)"
fi

# Step 3b: Delete the ServiceAccount (a Helm hook, so helm uninstall keeps it)
echo ""
echo "Step 3b: Deleting ServiceAccount..."
if kubectl get serviceaccount "$FULLNAME" -n "$NAMESPACE" >/dev/null 2>&1; then
    kubectl delete serviceaccount "$FULLNAME" -n "$NAMESPACE"
    echo "   ServiceAccount deleted"
else
    echo "   ServiceAccount not found (skipped)"
fi

# Step 3c: Delete what the certificate hooks leave behind. Helm deletes them
# after they succeed, but keeps them when a hook fails, and 0.0.2 kept the
# create-job RBAC in any case.
echo ""
echo "Step 3c: Deleting leftover certificate hook objects..."
kubectl delete -n "$NAMESPACE" --ignore-not-found \
    "job/$FULLNAME-create-secret" "job/$FULLNAME-patch" \
    "serviceaccount/$FULLNAME-admission" \
    "role/$FULLNAME-create-job" "rolebinding/$FULLNAME-create-job" \
    "role/$FULLNAME-patch-job" "rolebinding/$FULLNAME-patch-job"
kubectl delete --ignore-not-found \
    "clusterrole/$FULLNAME-patch-job" "clusterrolebinding/$FULLNAME-patch-job"

# Step 4: Delete Leader Election Lease
echo ""
echo "Step 4: Deleting Leader Lease..."
if kubectl get lease gpu-descheduler.hami.io -n "$NAMESPACE" >/dev/null 2>&1; then
    kubectl delete lease gpu-descheduler.hami.io -n "$NAMESPACE"
    echo "   Leader Lease deleted"
else
    echo "   Leader Lease not found (skipped)"
fi

# Step 5: Clean up residual Pods
echo ""
echo "Step 5: Cleaning up residual Pods..."
POD_COUNT=$(kubectl get pod -n "$NAMESPACE" -l "app=$FULLNAME,release=$RELEASE" --no-headers 2>/dev/null | wc -l)
if [ "$POD_COUNT" -gt 0 ]; then
    kubectl delete pod -n "$NAMESPACE" -l "app=$FULLNAME,release=$RELEASE" --force --grace-period=0 2>/dev/null || true
    sleep 2
    echo "   Residual Pods cleaned up"
else
    echo "   No residual Pods (skipped)"
fi

# Step 6: Verify cleanup
echo ""
echo "Step 6: Verifying cleanup..."
sleep 3

REMAINING_PODS=$(kubectl get all -n "$NAMESPACE" -l "app=$FULLNAME,release=$RELEASE" 2>/dev/null | grep -v "^$" | tail -n +2 | wc -l)
REMAINING_SECRETS=$(kubectl get secret -n "$NAMESPACE" | grep "^$FULLNAME-cert \|^gpu-descheduler-webhook-tls \|^$CERT_SECRET " | wc -l)
REMAINING_CRDS=$(kubectl get crd | grep hamipodplacements | wc -l)

if [ "$REMAINING_PODS" -eq 0 ] && [ "$REMAINING_SECRETS" -eq 0 ] && [ "$REMAINING_CRDS" -eq 0 ]; then
    echo "   All resources cleaned up"
    EXIT_CODE=0
else
    echo "   Some resources may remain:"
    [ "$REMAINING_PODS" -gt 0 ] && echo "      - Pods: $REMAINING_PODS"
    [ "$REMAINING_SECRETS" -gt 0 ] && echo "      - Secrets: $REMAINING_SECRETS"
    [ "$REMAINING_CRDS" -gt 0 ] && echo "      - CRDs: $REMAINING_CRDS"
    EXIT_CODE=1
fi

echo ""
echo "=============================================="
if [ $EXIT_CODE -eq 0 ]; then
    echo "Uninstall complete! Environment is clean"
    echo ""
    echo "The README explains how to install it again."
else
    echo "Uninstall complete, but some resources remain"
    echo ""
    echo "Please check manually:"
    echo "   kubectl get all -n $NAMESPACE -l app=$FULLNAME"
fi
echo "=============================================="

exit $EXIT_CODE