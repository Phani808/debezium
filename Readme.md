# Debezium PostgreSQL CDC Setup

A complete Docker-based setup for Change Data Capture (CDC) from PostgreSQL to Kafka using Debezium.

## 📋 Overview

This project demonstrates real-time data streaming from PostgreSQL to Apache Kafka using Debezium Connect. It captures database changes (INSERT, UPDATE, DELETE) and streams them to Kafka topics automatically.

## 🏗 Architecture

```
PostgreSQL → Debezium Connect → Apache Kafka → Consumers
```

## 🚀 Quick Start

### Prerequisites

- Docker and Docker Compose
- Access to a Kafka cluster (or use the provided setup)
- Basic knowledge of PostgreSQL and Kafka

### 1. Start the Services

```bash
# Clone and navigate to the project
cd debezium

# Start the services
docker compose up -d
```

### 2. Verify Services are Running

```bash
# Check all containers
docker ps

# Expected output:
# postgres    running
# kconnect    running
```

### 3. Test Debezium Connect

```bash
# Test Connect REST API
curl -s http://localhost:8083/ | jq

# Check available connectors
curl -s http://localhost:8083/connector-plugins | jq
```

### 4. Create PostgreSQL Connector

```bash
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "postgres-connector",
    "config": {
      "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
      "database.hostname": "postgres",
      "database.port": "5432",
      "database.user": "postgres",
      "database.password": "postgres",
      "database.dbname": "postgres",
      "database.server.name": "postgres-server",
      "plugin.name": "pgoutput",
      "slot.name": "debezium",
      "publication.name": "dbz_publication",
      "table.include.list": "public.*"
    }
  }'
```

### 5. Verify Connector Status

```bash
curl -s http://localhost:8083/connectors/postgres-connector/status | jq
```

## 🧪 Testing CDC Pipeline

### 1. Connect to PostgreSQL

```bash
docker exec -it postgres psql -U postgres -d postgres
```

### 2. Create Test Data

```sql
-- Create test table
CREATE TABLE test_users (
    id SERIAL PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    email VARCHAR(100) UNIQUE NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Insert sample data
INSERT INTO test_users (name, email) VALUES
('John Doe', 'john@example.com'),
('Jane Smith', 'jane@example.com'),
('Bob Johnson', 'bob@example.com');

-- Make changes to test CDC
UPDATE test_users SET name = 'John Updated' WHERE id = 1;
DELETE FROM test_users WHERE id = 2;
```

### 3. Monitor Kafka Topics

```bash
# List PostgreSQL topics
kafka-topics.sh --list --bootstrap-server 3.226.45.174:9092 | grep postgres

# Consume messages from test_users topic
kafka-console-consumer.sh \
  --bootstrap-server 3.226.45.174:9092 \
  --topic postgres.public.test_users \
  --from-beginning
```

## 📊 Expected Message Formats

### INSERT Operation
```json
{
  "before": null,
  "after": {
    "id": 1,
    "name": "John Doe",
    "email": "john@example.com",
    "created_at": 1762924056502000
  },
  "source": {...},
  "op": "c",
  "ts_ms": 1762924500000
}
```

### UPDATE Operation
```json
{
  "before": null,
  "after": {
    "id": 1,
    "name": "John Updated",
    "email": "john@example.com",
    "created_at": 1762924056502000
  },
  "source": {...},
  "op": "u",
  "ts_ms": 1762924600000
}
```

### DELETE Operation
```json
{
  "before": {
    "id": 2,
    "name": "Jane Smith",
    "email": "jane@example.com",
    "created_at": 1762924056502000
  },
  "after": null,
  "source": {...},
  "op": "d",
  "ts_ms": 1762924700000
}
```

## 🔧 Configuration

### PostgreSQL Connector Config

| Parameter | Value | Description |
|-----------|-------|-------------|
| `database.hostname` | `postgres` | PostgreSQL host |
| `database.port` | `5432` | PostgreSQL port |
| `database.user` | `postgres` | Database user |
| `database.password` | `postgres` | Database password |
| `database.server.name` | `postgres-server` | Logical server name |
| `plugin.name` | `pgoutput` | PostgreSQL logical decoding plugin |
| `slot.name` | `debezium` | Replication slot name |
| `table.include.list` | `public.*` | Tables to monitor |

### Docker Compose Services

- **postgres**: PostgreSQL 13 with Debezium example database
- **kconnect**: Debezium Connect service
## 🛠 Troubleshooting

### Common Issues

1. **Connector fails to start**
   ```bash
   # Check connector status
   curl -s http://localhost:8083/connectors/postgres-connector/status | jq

   # Check logs
   docker logs kconnect
   ```

2. **No messages in Kafka topics**
   ```bash
   # Verify PostgreSQL is accessible
   docker exec kconnect nc -zv postgres 5432

   # Check replication slot
   docker exec -it postgres psql -U postgres -c "SELECT * FROM pg_replication_slots;"
   ```

3. **Topic not created**
   ```bash
   # Manually create internal topics
   kafka-topics.sh --create --topic my_connect_configs --bootstrap-server 3.226.45.174:9092 --replication-factor 1 --partitions 1 --config cleanup.policy=compact
   ```

### Useful Commands

```bash
# Check PostgreSQL replication settings
docker exec -it postgres psql -U postgres -c "SELECT name, setting FROM pg_settings WHERE name IN ('wal_level', 'max_replication_slots', 'max_wal_senders');"

# List all connectors
curl -s http://localhost:8083/connectors | jq

# Get connector config
curl -s http://localhost:8083/connectors/postgres-connector/config | jq

# Restart connector
curl -X POST http://localhost:8083/connectors/postgres-connector/restart
```

## 🧹 Cleanup

```bash
# Stop and remove containers
docker compose down

# Remove volumes (optional)
docker compose down -v

# Remove replication slot (if needed)
docker exec -it postgres psql -U postgres -c "SELECT pg_drop_replication_slot('debezium');"
```
