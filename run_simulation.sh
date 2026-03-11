#!/bin/bash
# Automated simulation runner for blue/green CDC

set -e

# Use virtual environment Python
PYTHON=".venv/bin/python3"

echo "=========================================="
echo "Blue/Green MySQL CDC Simulation"
echo "=========================================="

# Check if docker-compose is running
if ! docker ps | grep -q kafka; then
    echo "Error: Infrastructure not running. Please run 'docker-compose up -d' first"
    exit 1
fi

# Wait for Kafka Connect to be ready
echo ""
echo "Waiting for Kafka Connect to be ready..."
MAX_WAIT=120
ELAPSED=0
until curl -s http://localhost:8183/ > /dev/null; do
    if [ $ELAPSED -ge $MAX_WAIT ]; then
        echo "Timeout waiting for Kafka Connect"
        exit 1
    fi
    echo "  Kafka Connect is not ready yet. Waiting... (${ELAPSED}s/${MAX_WAIT}s)"
    sleep 5
    ELAPSED=$((ELAPSED + 5))
done
echo "✓ Kafka Connect is ready"

# Deploy blue connector
echo ""
echo "Deploying Debezium connector for blue database..."

# Check if connector exists and delete it
CONNECTOR_EXISTS=$(curl -s http://localhost:8183/connectors | grep -c "mysql-blue-connector" || true)
if [ "$CONNECTOR_EXISTS" -gt 0 ]; then
    echo "  Blue connector already exists, deleting..."
    curl -s -X DELETE http://localhost:8183/connectors/mysql-blue-connector > /dev/null
    sleep 2
fi

# Deploy the connector
RESPONSE=$(curl -s -X POST -H "Content-Type: application/json" \
    --data @debezium-blue-connector.json \
    http://localhost:8183/connectors)

# Check if deployment was successful
if echo "$RESPONSE" | grep -q '"name"'; then
    echo "✓ Blue connector deployed"
else
    echo "✗ Failed to deploy blue connector:"
    echo "$RESPONSE"
    exit 1
fi

# Wait for connector to be ready
echo ""
echo "Waiting for blue connector to be running..."
MAX_WAIT=30
ELAPSED=0
while [ $ELAPSED -lt $MAX_WAIT ]; do
    STATUS=$(curl -s http://localhost:8183/connectors/mysql-blue-connector/status 2>/dev/null | $PYTHON -c "import sys, json; data=json.load(sys.stdin); print(data.get('connector', {}).get('state', 'UNKNOWN'))" 2>/dev/null || echo "UNKNOWN")

    if [ "$STATUS" = "RUNNING" ]; then
        echo "✓ Connector status: $STATUS"
        break
    fi

    echo "  Connector status: $STATUS (waiting...)"
    sleep 2
    ELAPSED=$((ELAPSED + 2))
done

if [ "$STATUS" != "RUNNING" ]; then
    echo "⚠ Warning: Connector not in RUNNING state, but continuing..."
fi

echo ""
echo "=========================================="
echo "Starting simulation in 3 seconds..."
echo "=========================================="
sleep 3

# Consumer is already running in Docker
echo ""
echo "CDC consumer is running in Docker (container: cdc-consumer)"
echo "View logs: docker logs -f cdc-consumer"

# Start orchestrator in Docker exec
echo ""
echo "Starting orchestrator (will trigger switch after 10s)..."
docker exec -d cdc-consumer python orchestrator.py
sleep 2

# Start client (will write 1-20 with 2s intervals = 40s total)
echo ""
echo "=========================================="
echo "Starting client (writing sequences 1-20)..."
echo "=========================================="
docker exec cdc-consumer python client.py

# Wait a bit for remaining events to be processed
echo ""
echo "Waiting for CDC events to be processed..."
sleep 5

# Show results
echo ""
echo "=========================================="
echo "Simulation Results"
echo "=========================================="

echo ""
echo "Client sequences written (check logs above)"
echo ""

echo "CDC Events in target database:"
docker exec -it mysql-target mysql -uapp -papppass targetdb -e "SELECT source_db, seq_number, operation, received_at FROM cdc_events ORDER BY seq_number;" 2>/dev/null || echo "Could not query target database"

echo ""
echo "Total events by source:"
docker exec -it mysql-target mysql -uapp -papppass targetdb -e "SELECT source_db, COUNT(*) as count FROM cdc_events GROUP BY source_db;" 2>/dev/null || echo "Could not query target database"

echo ""
echo "=========================================="
echo "Simulation Complete!"
echo "=========================================="
echo ""
echo "To view detailed logs:"
echo "  docker logs cdc-consumer"
echo "  docker logs kafka-connect-cdc"
echo ""
echo "To clean up:"
echo "  docker-compose down -v"
