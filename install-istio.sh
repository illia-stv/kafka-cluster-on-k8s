#!/bin/bash

set -e

CLUSTER_NAME="${1:-kafka-cluster}"
ISTIO_PROFILE="${2:-default}"

echo "🔷 Installing Istio on Kind cluster: ${CLUSTER_NAME}"
echo "   Profile: ${ISTIO_PROFILE}"
echo ""

# Ensure we're targeting the right cluster
if ! kubectl config current-context | grep -q "${CLUSTER_NAME}"; then
    if kubectl config get-contexts -o name | grep -q "kind-${CLUSTER_NAME}"; then
        echo "📌 Switching to context kind-${CLUSTER_NAME}"
        kubectl config use-context "kind-${CLUSTER_NAME}"
    else
        echo "❌ Cluster '${CLUSTER_NAME}' not found. Create it first with: ./setup.sh"
        echo "   Available contexts:"
        kubectl config get-contexts -o name
        exit 1
    fi
fi

# Resolve istioctl: use PATH or download into a temp dir
ISTIOCTL=""
if command -v istioctl &> /dev/null; then
    ISTIOCTL="istioctl"
    echo "📌 Using istioctl from PATH"
else
    echo "📥 istioctl not in PATH, downloading latest Istio..."
    TMPDIR=$(mktemp -d)
    trap "rm -rf '$TMPDIR'" EXIT
    (
        cd "$TMPDIR"
        curl -sL https://istio.io/downloadIstio | sh -
    )
    ISTIO_DIR=$(find "$TMPDIR" -maxdepth 1 -type d -name 'istio-*' 2>/dev/null | head -1)
    if [ -z "$ISTIO_DIR" ] || [ ! -x "$ISTIO_DIR/bin/istioctl" ]; then
        echo "❌ Failed to download istioctl. Install manually:"
        echo "   curl -L https://istio.io/downloadIstio | sh -"
        echo "   sudo mv istio-*/bin/istioctl /usr/local/bin/"
        exit 1
    fi
    ISTIOCTL="$ISTIO_DIR/bin/istioctl"
    echo "   Using $ISTIOCTL"
fi
echo ""

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
MESH_STATS_FILE="${SCRIPT_DIR}/istio-meshconfig-proxy-stats.yaml"

echo "📦 Installing Istio (profile=${ISTIO_PROFILE})..."
if [[ -f "${MESH_STATS_FILE}" ]]; then
  echo "   (including meshConfig.proxyStatsMatcher so istio_requests_total etc. are exposed)"
  "$ISTIOCTL" install --set profile="${ISTIO_PROFILE}" -f "${MESH_STATS_FILE}" -y
else
  "$ISTIOCTL" install --set profile="${ISTIO_PROFILE}" -y
fi

echo ""
echo "🏷️  Labeling kafka namespace for sidecar injection..."
kubectl label namespace kafka istio-injection=enabled --overwrite

echo ""
echo "🔄 Restarting Kafka and Zookeeper pods to inject Istio sidecars..."
kubectl rollout restart statefulset/kafka -n kafka
kubectl rollout restart statefulset/zookeeper -n kafka

echo "⏳ Waiting for rollout..."
kubectl rollout status statefulset/kafka -n kafka --timeout=300s
kubectl rollout status statefulset/zookeeper -n kafka --timeout=120s

echo ""
echo "✅ Istio setup complete!"
echo ""
echo "📊 Pods (should show 2/2 READY with istio-proxy sidecar):"
kubectl get pods -n kafka
echo ""
echo "🔍 Verify sidecar: kubectl get pod -n kafka -l app=kafka -o jsonpath='{.items[0].spec.containers[*].name}'"
echo "   (should include 'istio-proxy')"
echo ""
echo "📝 Optional: install Istio addons (prometheus, kiali, etc.):"
echo "   kubectl apply -f https://raw.githubusercontent.com/istio/istio/master/samples/addons/prometheus.yaml"
echo "   kubectl apply -f https://raw.githubusercontent.com/istio/istio/master/samples/addons/kiali.yaml"
echo ""
