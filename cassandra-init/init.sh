#!/bin/bash
# Waits for Cassandra cluster to be ready, then applies schema.cql

HOST=${CASSANDRA_HOST:-cassandra-1}
MAX_RETRIES=60
RETRY_INTERVAL=5

echo "[cassandra-init] Waiting for Cassandra at $HOST..."

for i in $(seq 1 $MAX_RETRIES); do
    if cqlsh "$HOST" -e "DESCRIBE KEYSPACES" > /dev/null 2>&1; then
        echo "[cassandra-init] Cassandra is ready. Applying schema..."
        cqlsh "$HOST" -f /schema.cql
        echo "[cassandra-init] Schema applied successfully."
        exit 0
    fi
    echo "[cassandra-init] Attempt $i/$MAX_RETRIES failed, retrying in ${RETRY_INTERVAL}s..."
    sleep $RETRY_INTERVAL
done

echo "[cassandra-init] ERROR: Cassandra did not become ready in time."
exit 1
