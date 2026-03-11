#!/bin/bash
# Setup script for blue/green CDC simulation

set -e

echo "=========================================="
echo "Blue/Green MySQL CDC Simulation Setup"
echo "=========================================="

# Wait for Kafka Connect to be ready
echo "Waiting for Kafka Connect to be ready..."
until curl -s http://localhost:8183/ > /dev/null; do
    echo "Kafka Connect is not ready yet. Waiting..."
    sleep 5
done
echo "✓ Kafka Connect is ready"

# Deploy blue connector
echo ""
echo "Deploying Debezium connector for blue database..."
curl -X POST -H "Content-Type: application/json" \
    --data @debezium-blue-connector.json \
    http://localhost:8183/connectors

echo ""
echo "✓ Blue connector deployed"

# Check connector status
echo ""
echo "Checking connector status..."
sleep 3
curl -s http://localhost:8183/connectors/mysql-blue-connector/status | python3 -m json.tool

echo ""
echo "=========================================="
echo "Setup complete!"
echo "=========================================="
echo ""
echo "Next steps:"
echo "1. Run the Python client: python3 client.py"
echo "2. Run the CDC consumer: python3 consumer.py"
echo "3. Run the orchestrator (during writes): python3 orchestrator.py"
echo ""
echo "Useful commands:"
echo "- Check HAProxy stats: http://localhost:8404"
echo "- Check Kafka Connect: curl http://localhost:8183/connectors"
echo "- Check blue DB: mysql -h 127.0.0.1 -P 3306 -u app -papppass testdb"
echo "- Check green DB: mysql -h 127.0.0.1 -P 3307 -u app -papppass testdb"
echo "- Check target DB: mysql -h 127.0.0.1 -P 3309 -u app -papppass targetdb"
