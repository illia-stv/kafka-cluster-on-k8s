#!/usr/bin/env python3
"""Register Avro value schema in Schema Registry (idempotent).

Runs in app containers after the Istio sidecar is up so STRICT mTLS works.
Init containers run before the sidecar and cannot reach mesh services reliably.
"""
import json
import os
import sys
import time
import urllib.error
import urllib.request

SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081").rstrip("/")
TOPIC = os.getenv("KAFKA_TOPIC", "test-topic")
SUBJECT = os.getenv("SCHEMA_REGISTRY_SUBJECT", f"{TOPIC}-value")

SCHEMA = {
    "type": "record",
    "name": "Message",
    "namespace": "com.example",
    "fields": [{"name": "message", "type": "string"}],
}


def _wait_for_registry() -> None:
    base = SCHEMA_REGISTRY_URL
    print(f"Waiting for Schema Registry at {base}...")
    while True:
        try:
            # /config is a lightweight endpoint that exists on Confluent SR
            req = urllib.request.Request(f"{base}/config", method="GET")
            urllib.request.urlopen(req, timeout=5)
            print("Schema Registry is up.")
            return
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            print(f"  Schema Registry not ready ({e!r}), retrying in 2s...")
            time.sleep(2)


def _register() -> None:
    schema_str = json.dumps(SCHEMA)
    body = json.dumps({"schema": schema_str}).encode("utf-8")
    url = f"{SCHEMA_REGISTRY_URL}/subjects/{SUBJECT}/versions"
    print(f"Registering Avro schema for subject {SUBJECT}...")
    req = urllib.request.Request(
        url,
        data=body,
        headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = resp.read().decode("utf-8")
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        if e.code == 409 or "409" in raw:
            print("Schema version conflict / already exists; continuing.")
            return
        if e.code in (401, 403, 404):
            print(f"Schema Registry error {e.code}: {raw}", file=sys.stderr)
            raise
        print(f"Schema Registry returned {e.code}: {raw} (continuing if idempotent)")
        return

    if '"id"' in raw:
        print("Schema registered successfully.")
    else:
        print(f"Unexpected response: {raw}")


def main() -> None:
    _wait_for_registry()
    _register()
    print("Done.")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:  # noqa: BLE001
        print(f"register_avro_schema_once failed: {exc}", file=sys.stderr)
        sys.exit(1)
