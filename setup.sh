#!/bin/bash

set -e

# Default overlay to dev if not specified
OVERLAY="${1:-dev}"
CLUSTER_NAME="kafka-cluster"
ISTIO_PROFILE="${ISTIO_PROFILE:-default}"

echo "🚀 Setting up Kafka cluster with Kind..."
echo "📋 Using overlay: ${OVERLAY}"

# Check if kind is installed
if ! command -v kind &> /dev/null; then
    echo "❌ Kind is not installed. Please install it first:"
    echo "   curl -Lo ./kind https://kind.sigs.k8s.io/dl/v0.20.0/kind-linux-amd64"
    echo "   chmod +x ./kind"
    echo "   sudo mv ./kind /usr/local/bin/kind"
    exit 1
fi

# Check if kubectl is installed
if ! command -v kubectl &> /dev/null; then
    echo "❌ kubectl is not installed. Please install it first."
    exit 1
fi

# Validate overlay exists
OVERLAY_PATH="k8s/overlays/${OVERLAY}"
if [ ! -d "$OVERLAY_PATH" ]; then
    echo "❌ Overlay '${OVERLAY}' not found at ${OVERLAY_PATH}"
    echo "   Available overlays:"
    ls -1 k8s/overlays/ 2>/dev/null || echo "   (none found)"
    exit 1
fi

install_istio_if_needed() {
    echo "🔷 Ensuring Istio is installed..."
    if kubectl get ns istio-system >/dev/null 2>&1 \
        && kubectl -n istio-system get deploy istiod >/dev/null 2>&1; then
        echo "   Istio appears installed. Running install script for idempotent reconciliation..."
    fi

    ./install-istio.sh "${CLUSTER_NAME}" "${ISTIO_PROFILE}"
}

install_argocd() {
    echo "🧭 Installing/Updating Argo CD..."
    kubectl apply -f k8s/argocd/namespace.yaml
    kubectl apply -n argocd -f https://raw.githubusercontent.com/argoproj/argo-cd/v2.13.3/manifests/install.yaml
    kubectl wait --for=condition=Established crd/applications.argoproj.io --timeout=300s || true
    kubectl wait --for=condition=available deployment/argocd-server -n argocd --timeout=300s || true
    kubectl apply -f k8s/argocd/application.yaml
    kubectl wait --for=condition=available deployment/argocd-server -n argocd --timeout=300s || true
}

# Create kind cluster (skip if already exists)
if kind get clusters | grep -q "^${CLUSTER_NAME}$"; then
    echo "⚠️  Cluster '${CLUSTER_NAME}' already exists. Skipping cluster creation."
    echo "   To recreate, run: kind delete cluster --name ${CLUSTER_NAME}"
else
    echo "📦 Creating Kind cluster..."
    kind create cluster --config kind-config.yaml --name "${CLUSTER_NAME}"

    # Wait for cluster to be ready
    echo "⏳ Waiting for cluster to be ready..."
    kubectl wait --for=condition=Ready nodes --all --timeout=300s
fi

# Deploy using Kustomize
echo "📦 Deploying Kafka cluster using Kustomize (overlay: ${OVERLAY})..."
# -n kafka ensures generated objects (e.g. ConfigMaps from configMapGenerator)
# land in the kafka namespace instead of default.
if ! kubectl apply -n kafka -k "${OVERLAY_PATH}"; then
    echo "⚠️  Initial apply failed (likely missing Istio CRDs on a fresh cluster)."
    echo "🔧 Installing Istio, then retrying apply..."
    install_istio_if_needed
    kubectl apply -n kafka -k "${OVERLAY_PATH}"
fi

# Wait for Zookeeper to be ready
echo "⏳ Waiting for Zookeeper to be ready..."
kubectl wait --for=condition=ready pod -l app=zookeeper -n kafka --timeout=300s || true

# Wait for Kafka to be ready
echo "⏳ Waiting for Kafka brokers to be ready..."
kubectl wait --for=condition=ready pod -l app=kafka -n kafka --timeout=600s || true

# Always run Istio setup from setup.sh so namespace labeling and
# sidecar rollout happen in one command, even on existing clusters.
install_istio_if_needed

# Restart all workloads so every pod picks up sidecar injection.
echo "🔄 Restarting all kafka namespace workloads for sidecar injection..."
kubectl -n kafka get deploy -o name | while read -r d; do kubectl -n kafka rollout restart "$d"; done || true
kubectl -n kafka get statefulset -o name | while read -r s; do kubectl -n kafka rollout restart "$s"; done || true
kubectl -n kafka rollout status statefulset/kafka --timeout=600s || true
kubectl -n kafka rollout status statefulset/zookeeper --timeout=300s || true

echo "📦 Deploying Schema Registry (after Kafka is ready)..."
kubectl apply -f k8s/base/schema-registry/schema-registry-service.yaml
kubectl apply -f k8s/base/schema-registry/schema-registry-deployment.yaml
kubectl wait --for=condition=ready pod -l app=schema-registry -n kafka --timeout=300s || true

install_argocd

echo ""
echo "✅ Kafka cluster setup complete!"
echo ""
echo "📊 Cluster status:"
kubectl get pods -n kafka
echo ""
echo "🔍 To check logs:"
echo "   kubectl logs -f kafka-0 -n kafka"
echo ""
echo "🌐 To access Kafka from within the cluster:"
echo "   kafka-0.kafka:9092, kafka-1.kafka:9092, kafka-2.kafka:9092"
echo ""
echo "📝 To preview Kustomize output:"
echo "   kubectl kustomize k8s/overlays/${OVERLAY}"
echo ""
echo "🧹 To clean up:"
echo "   kind delete cluster --name ${CLUSTER_NAME}"
echo ""
echo "💡 Usage:"
echo "   ./setup.sh [overlay]  # overlay: dev (default) or prod"

