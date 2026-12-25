#!/usr/bin/env bash
set -euo pipefail

cluster_name="odp-local"
config="infrastructure/environments/local/kind-config.yaml"

if kind get clusters | grep -qx "$cluster_name"; then
  echo "Kind cluster $cluster_name already exists"
else
  kind create cluster --config "$config"
fi

# Read the real Kubernetes API server endpoint IP so standalone egress policies
# allow only that /32 instead of 0.0.0.0/0.
API_SERVER_IP="$(kubectl -n default get endpoints kubernetes -o jsonpath='{.subsets[0].addresses[0].ip}')"
if ! [[ "$API_SERVER_IP" =~ ^[0-9]+(\.[0-9]+){3}$ ]]; then
  echo "Failed to determine Kubernetes API server endpoint IP (got: '$API_SERVER_IP')" >&2
  exit 1
fi
export API_SERVER_IP

kubectl apply -f deployment/kubernetes/base/namespaces.yaml
./scripts/local-secrets.sh

# Mirror the root Polaris credential into the data namespace for standalone clients.
# Cross-namespace Secret references are intentionally impossible in Kubernetes.
polaris_secret="$(kubectl -n odp-system get secret polaris-root-credentials -o jsonpath='{.data.client-secret}' | python3 -c 'import base64,sys; print(base64.b64decode(sys.stdin.buffer.read()).decode())')"
kubectl -n odp-data create secret generic polaris-client-credentials \
  --from-literal=client-secret="$polaris_secret" --dry-run=client -o yaml | kubectl apply -f -

./scripts/build-local-images.sh

kubectl -n odp-system delete job polaris-bootstrap polaris-catalog-setup --ignore-not-found >/dev/null 2>&1 || true
rendered_manifests="$(mktemp)"
trap 'rm -f "$rendered_manifests"' EXIT
kubectl kustomize deployment/kubernetes/standalone \
  | sed "s|cidr: 192.0.2.1/32|cidr: ${API_SERVER_IP}/32|g" > "$rendered_manifests"
if grep -q '192\.0\.2\.1/32' "$rendered_manifests" || [[ "$(grep -cF "cidr: ${API_SERVER_IP}/32" "$rendered_manifests")" -lt 2 ]]; then
  echo "Failed to render API server IP (${API_SERVER_IP}/32) into standalone network policies" >&2
  exit 1
fi
kubectl apply -f "$rendered_manifests"

echo "Waiting for standalone services..."
kubectl -n odp-data rollout status deployment/postgres --timeout=180s
kubectl -n odp-data rollout status deployment/garage --timeout=180s
kubectl -n odp-data rollout status deployment/kafka --timeout=240s
kubectl -n odp-data rollout status deployment/debezium-connect --timeout=300s
kubectl -n odp-system wait --for=condition=complete job/polaris-bootstrap --timeout=240s
kubectl -n odp-system rollout status deployment/polaris --timeout=300s
kubectl -n odp-system wait --for=condition=complete job/polaris-catalog-setup --timeout=240s
kubectl -n odp-data rollout status deployment/trino --timeout=300s
kubectl -n odp-data rollout status deployment/spark-client --timeout=180s
kubectl -n odp-system rollout status deployment/airflow --timeout=420s
kubectl -n odp-observability rollout status deployment/otel-collector --timeout=180s
kubectl -n odp-observability rollout status deployment/prometheus --timeout=180s
kubectl -n odp-observability rollout status deployment/grafana --timeout=240s

echo
echo "Standalone platform is ready."
echo "Run: make smoke-test"
echo "Credentials: source .local/credentials.env"
