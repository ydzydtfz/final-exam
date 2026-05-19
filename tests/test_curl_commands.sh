#!/bin/bash
BASE="http://localhost:5000/api/v1"
echo "=== health ==="
curl -s $BASE/health | jq
echo "=== sensors ==="
curl -s $BASE/sensors | jq
echo "=== latest temperature ==="
curl -s $BASE/sensors/temperature/latest | jq
echo "=== stats humidity 7 days ==="
curl -s "$BASE/sensors/humidity/stats?days=7" | jq
echo "=== anomalies limit 5 ==="
curl -s "$BASE/anomalies?limit=5" | jq
echo "=== post reading ==="
curl -s -X POST $BASE/readings -H "Content-Type: application/json" -d '{"sensor":"temperature","value":36.5,"unit":"C","timestamp":"2025-05-19T10:00:00Z","source":"curl","anomaly":false}' | jq
