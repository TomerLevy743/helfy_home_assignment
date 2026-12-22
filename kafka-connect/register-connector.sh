#!/bin/sh
while true; do
  if curl -f http://kafka-connect:8083/connectors/helfy-debezium-connector/status | grep -q '"state":"RUNNING"'; then
    echo "Connector is RUNNING"
    exit 0
  fi

  if ! curl -f http://kafka-connect:8083/connectors/helfy-debezium-connector >/dev/null; then
    curl -f -X POST http://kafka-connect:8083/connectors \
      -H 'Content-Type: application/json' \
      --data-binary @/mysql-connector.json
  fi

  sleep 5
done