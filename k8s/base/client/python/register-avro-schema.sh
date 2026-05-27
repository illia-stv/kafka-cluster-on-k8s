#!/bin/sh
set -e

SCHEMA_REGISTRY_URL="${SCHEMA_REGISTRY_URL:-http://schema-registry:8081}"
SUBJECT="${SCHEMA_REGISTRY_SUBJECT:-test-topic-value}"

# Avro schema: record with a single string field "message"
SCHEMA='{"type":"record","name":"Message","namespace":"com.example","fields":[{"name":"message","type":"string"}]}'
# Escape for JSON string value: backslash and double-quote
SCHEMA_ESC=$(echo "$SCHEMA" | sed 's/\\/\\\\/g; s/"/\\"/g')
BODY="{\"schema\":\"${SCHEMA_ESC}\"}"

echo "Waiting for Schema Registry at ${SCHEMA_REGISTRY_URL}..."
until wget -q -O /dev/null "${SCHEMA_REGISTRY_URL}" 2>/dev/null; do
  echo "  Schema Registry not ready, retrying in 2s..."
  sleep 2
done
echo "Schema Registry is up."

echo "Registering Avro schema for subject ${SUBJECT}..."
RESP=$(wget -q -O - --post-data="$BODY" \
  --header="Content-Type: application/vnd.schemaregistry.v1+json" \
  "${SCHEMA_REGISTRY_URL}/subjects/${SUBJECT}/versions" 2>/dev/null) || true
echo "$RESP" | grep -q '"id"' && echo "Schema registered successfully." || echo "Schema may already exist or response: $RESP"
echo "Done."
