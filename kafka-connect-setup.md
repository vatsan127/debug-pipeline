# Kafka Connect Setup (ClickHouse Sink)

ClickHouse sink connectors on Confluent Platform 7.7.0 (`/opt/confluent-7.7.0`), Kafka Connect in standalone mode.

## Install Connector Plugin

Download the ClickHouse connector into the plugin path and restart Connect.

```bash
cd /tmp
curl -fL -o clickhouse-kafka-connect-v1.7.0.zip https://github.com/ClickHouse/clickhouse-kafka-connect/releases/download/v1.7.0/clickhouse-kafka-connect-v1.7.0.zip
unzip -q -o clickhouse-kafka-connect-v1.7.0.zip -d /opt/confluent-7.7.0/share/java/
sudo systemctl restart connect
```

Check the plugin is loaded.

```bash
curl -s http://localhost:8083/connector-plugins | grep -o 'com.clickhouse[^"]*'
```

Check the login to ClickHouse.

```bash
curl -s -u 'user:password' http://<clickhouse-ip>:8123/ --data-binary 'SELECT currentUser()'
```

---

## Create Connectors

`app-logs` to `general_logs`.

```bash
curl -s -X POST -H 'Content-Type: application/json' http://localhost:8083/connectors -d '{
  "name": "general-logs-sink",
  "config": {
    "connector.class": "com.clickhouse.kafka.connect.ClickHouseSinkConnector",
    "tasks.max": "1",
    "topics": "app-logs",
    "topic2TableMap": "app-logs=general_logs",
    "hostname": "<clickhouse-ip>",
    "port": "8123",
    "ssl": "false",
    "database": "debug_pipeline",
    "username": "user",
    "password": "password",
    "key.converter": "org.apache.kafka.connect.storage.StringConverter",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable": "false",
    "exactlyOnce": "false"
  }
}'
```

`error-logs` to `error_logs`.

```bash
curl -s -X POST -H 'Content-Type: application/json' http://localhost:8083/connectors -d '{
  "name": "error-logs-sink",
  "config": {
    "connector.class": "com.clickhouse.kafka.connect.ClickHouseSinkConnector",
    "tasks.max": "1",
    "topics": "error-logs",
    "topic2TableMap": "error-logs=error_logs",
    "hostname": "<clickhouse-ip>",
    "port": "8123",
    "ssl": "false",
    "database": "debug_pipeline",
    "username": "user",
    "password": "password",
    "key.converter": "org.apache.kafka.connect.storage.StringConverter",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable": "false",
    "exactlyOnce": "false"
  }
}'
```

---

## Manage Connectors

List connectors.

```bash
curl -s http://localhost:8083/connectors
```

Show connector and task status.

```bash
curl -s http://localhost:8083/connectors/<connector-name>/status
```

Restart a connector and its tasks.

```bash
curl -s -X POST "http://localhost:8083/connectors/<connector-name>/restart?includeTasks=true"
```

Delete a connector.

```bash
curl -s -X DELETE http://localhost:8083/connectors/<connector-name>
```
