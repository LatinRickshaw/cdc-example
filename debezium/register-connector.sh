#!/bin/bash

echo "Waiting for Debezium Connect to be ready..."
sleep 15

# Wait for Debezium Connect to be fully up
until curl -s http://localhost:8083/connectors > /dev/null 2>&1; do
  echo "Waiting for Debezium Connect..."
  sleep 5
done

echo "Registering MySQL CDC connector..."

curl -i -X POST -H "Accept:application/json" -H "Content-Type:application/json" \
  localhost:8083/connectors/ -d '{
    "name": "iot-sensor-connector",
    "config": {
      "connector.class": "io.debezium.connector.mysql.MySqlConnector",
      "tasks.max": "1",
      "database.hostname": "mysql",
      "database.port": "3306",
      "database.user": "root",
      "database.password": "rootpass",
      "database.server.id": "184054",
      "database.server.name": "iot_db",
      "database.include.list": "iot_sensors",
      "table.include.list": "iot_sensors.sensor_readings,iot_sensors.devices",
      "database.history.kafka.bootstrap.servers": "kafka:29092",
      "database.history.kafka.topic": "schema-changes.iot_sensors",
      "topic.prefix": "iot",
      "schema.history.internal.kafka.bootstrap.servers": "kafka:29092",
      "schema.history.internal.kafka.topic": "schema-changes.iot_sensors",
      "include.schema.changes": "true"
    }
  }'

echo ""
echo "Connector registered successfully!"
