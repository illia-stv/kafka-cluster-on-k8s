# Kafka Cluster on Kubernetes (Kind)

This project sets up a Kafka cluster with 3 brokers and 1 Zookeeper instance using Kind (Kubernetes in Docker).

## Architecture

- **Zookeeper**: 1 StatefulSet instance (required for Kafka coordination)
- **Kafka**: 3 StatefulSet instances (brokers) for high availability

## Prerequisites

- Docker installed and running
- [Kind](https://kind.sigs.k8s.io/) installed
- [kubectl](https://kubernetes.io/docs/tasks/tools/) installed

### Installing Kind

```bash
curl -Lo ./kind https://kind.sigs.k8s.io/dl/v0.20.0/kind-linux-amd64
chmod +x ./kind
sudo mv ./kind /usr/local/bin/kind
```

## Quick Start

1. Make the setup script executable:
```bash
chmod +x setup.sh
```

2. Run the setup script (uses `dev` overlay by default):
```bash
./setup.sh
```

Or specify an overlay:
```bash
./setup.sh dev   # Development environment (default)
./setup.sh prod  # Production environment
```

The script will:
- Create a Kind cluster (or skip if already exists)
- Deploy all resources using Kustomize
- Wait for all pods to be ready

### Optional: Istio

To run the Kafka cluster with Istio sidecars (observability, mTLS, traffic policies):

1. Install [istioctl](https://istio.io/latest/docs/setup/install/istioctl/) (e.g. `brew install istioctl` or from [downloads](https://istio.io/latest/docs/setup/install/istioctl/#download)).
2. After the cluster and Kafka are up, run:
```bash
./install-istio.sh
```
   This installs Istio (default profile), labels the `kafka` namespace for sidecar injection, and restarts Kafka and Zookeeper so they get the `istio-proxy` sidecar. Use `./install-istio.sh kafka-cluster minimal` for a lighter install.

### Optional: Argo CD (GitOps)

Install the [Argo CD](https://argo-cd.readthedocs.io/) control plane into the `argocd` namespace and register the GitOps `Application` (separate from `k8s/base` so it is not mixed with the Kafka app namespace):

```bash
kubectl apply -k k8s/argocd
```

Do **not** run `kubectl apply -f k8s/argocd/application.yaml` alone first — the `argocd` namespace and Argo CD CRDs come from the install above. (`kustomization.yaml` includes `application.yaml` after the upstream install.)

Wait for pods, then get the initial admin password and open the UI:

```bash
kubectl wait --for=condition=available deployment/argocd-server -n argocd --timeout=300s
kubectl -n argocd get secret argocd-initial-admin-secret -o jsonpath='{.data.password}' | base64 -d && echo
kubectl -n argocd port-forward svc/argocd-server 8080:443
```

Browse to `https://localhost:8080` (accept the TLS warning), login as `admin` with the password above.

To change the synced repo or path, edit `k8s/argocd/application.yaml` and run `kubectl apply -k k8s/argocd` again (or `kubectl apply -f k8s/argocd/application.yaml` **after** Argo CD is installed).

## Kustomize Structure

This project uses [Kustomize](https://kustomize.io/) for managing Kubernetes manifests with a base and overlays pattern:

```
k8s/
├── argocd/                        # Argo CD install (optional, separate from kafka base)
│   ├── kustomization.yaml
│   └── application.yaml           # Argo CD Application (GitOps) for k8s/overlays/dev
├── base/                          # Base manifests
│   ├── kustomization.yaml        # Base kustomization config
│   ├── namespace.yaml
│   ├── zookeeper-*.yaml
│   └── kafka-*.yaml
└── overlays/
    ├── dev/                      # Development overlay
    │   └── kustomization.yaml
    └── prod/                     # Production overlay
        └── kustomization.yaml
```

### Using Kustomize

**Preview what will be deployed:**
```bash
# Preview dev overlay
kubectl kustomize k8s/overlays/dev

# Preview prod overlay
kubectl kustomize k8s/overlays/prod
```

**Deploy using Kustomize:**
```bash
# Deploy dev environment
kubectl apply -k k8s/overlays/dev

# Deploy prod environment
kubectl apply -k k8s/overlays/prod
```

**Customize overlays:**

You can customize each overlay by:
1. Adding patch files (strategic merge or JSON patches)
2. Modifying the `kustomization.yaml` in each overlay
3. Overriding resources, replicas, images, etc.

Example: To increase Kafka replicas in prod, create `k8s/overlays/prod/kafka-statefulset-patch.yaml`:
```yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: kafka
spec:
  replicas: 5
```

Then reference it in `k8s/overlays/prod/kustomization.yaml`:
```yaml
patchesStrategicMerge:
  - kafka-statefulset-patch.yaml
```

## Manual Setup

If you prefer to set up manually:

```bash
# Create Kind cluster
kind create cluster --config kind-config.yaml --name kafka-cluster

# Deploy using Kustomize
kubectl apply -k k8s/overlays/dev

# Wait for pods
kubectl wait --for=condition=ready pod -l app=zookeeper -n kafka --timeout=300s
kubectl wait --for=condition=ready pod -l app=kafka -n kafka --timeout=600s
```

## Verify Installation

Check the status of all pods:

```bash
kubectl get pods -n kafka
```

You should see:
- 1 Zookeeper pod: `zookeeper-0`
- 3 Kafka pods: `kafka-0`, `kafka-1`, `kafka-2`

## Accessing Kafka

### From within the cluster

Kafka brokers are accessible via:
- `kafka-0.kafka:9092`
- `kafka-1.kafka:9092`
- `kafka-2.kafka:9092`

Or use the headless service:
- `kafka.kafka:9092` (resolves to all brokers)

### Port Forwarding (for external access)

To access Kafka from your local machine:

```bash
# Port forward from your machine to the Kafka service
kubectl port-forward -n kafka svc/kafka 9092:9092
```

Then connect to `localhost:9092`

### Python producer / consumer (from your machine)

Example Python scripts are in `python/`:

```bash
cd python
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# In one terminal: run consumer
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 KAFKA_TOPIC=test-topic python consumer.py

# In another terminal: run producer
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 KAFKA_TOPIC=test-topic python producer.py
```

By default, both scripts talk to `localhost:9092` and topic `test-topic`. You can override
`KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`, and (for the consumer) `KAFKA_GROUP_ID`.

## Testing Kafka

### Using kubectl exec

```bash
# Get a shell in a Kafka pod
kubectl exec -it kafka-0 -n kafka -- bash

# Create a topic
kafka-topics --create --topic test-topic --bootstrap-server localhost:9092 --partitions 3 --replication-factor 3

# List topics
kafka-topics --list --bootstrap-server localhost:9092

# Produce messages
kafka-console-producer --topic test-topic --bootstrap-server localhost:9092

# Consume messages (in another terminal)
kubectl exec -it kafka-0 -n kafka -- kafka-console-consumer --topic test-topic --from-beginning --bootstrap-server localhost:9092
```

## Configuration

### Kafka Configuration

Key settings in `k8s/base/kafka-statefulset.yaml`:
- Replication factor: 3
- Min in-sync replicas: 2
- Partitions: 3 (default)
- Storage: 20Gi per broker
- Replicas: 3 brokers

### Zookeeper Configuration

Key settings in `k8s/base/zookeeper-statefulset.yaml`:
- Storage: 10Gi
- Client port: 2181
- Replicas: 1

### Customizing via Overlays

You can customize these settings per environment by creating patch files in the overlay directories. See the Kustomize Structure section above for examples.

## Monitoring

### View Logs

```bash
# Zookeeper logs
kubectl logs -f zookeeper-0 -n kafka

# Kafka logs
kubectl logs -f kafka-0 -n kafka
kubectl logs -f kafka-1 -n kafka
kubectl logs -f kafka-2 -n kafka
```

### Check Pod Status

```bash
kubectl get pods -n kafka -o wide
```

### Describe Resources

```bash
kubectl describe statefulset kafka -n kafka
kubectl describe statefulset zookeeper -n kafka
```

## Cleanup

To delete the entire cluster:

```bash
kind delete cluster --name kafka-cluster
```

To delete only the Kafka resources:

```bash
kubectl delete namespace kafka
```

## Troubleshooting

### Pods not starting

Check pod status and events:
```bash
kubectl describe pod <pod-name> -n kafka
kubectl get events -n kafka --sort-by='.lastTimestamp'
```

### Storage issues

Kind uses local storage. If you see storage-related errors, ensure Docker has enough disk space.

### Connection issues

Ensure Zookeeper is fully ready before Kafka starts. The setup script waits for Zookeeper, but if deploying manually, make sure to wait.

## Files Structure

```
.
├── kind-config.yaml          # Kind cluster configuration
├── k8s/
│   ├── base/                 # Base Kustomize manifests
│   │   ├── kustomization.yaml
│   │   ├── namespace.yaml
│   │   ├── zookeeper-*.yaml
│   │   └── kafka-*.yaml
│   └── overlays/             # Environment-specific overlays
│       ├── dev/
│       │   └── kustomization.yaml
│       └── prod/
│           └── kustomization.yaml
├── setup.sh                  # Automated setup script
└── README.md                 # This file
```

