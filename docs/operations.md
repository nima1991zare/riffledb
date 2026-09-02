# RiffleDB Operations Guide

## Deployment

### Single Node (Development)

```bash
docker run -d \
  --name riffledb \
  -p 5433:5433 \
  -v riffledb-data:/data \
  riffledb/riffledb:latest \
  --data-dir /data --bind 0.0.0.0:5433
```

### Three Node Cluster (Production)

```bash
cd docker
docker-compose up -d
```

### Kubernetes

```yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: riffledb
spec:
  serviceName: riffledb
  replicas: 3
  selector:
    matchLabels:
      app: riffledb
  template:
    metadata:
      labels:
        app: riffledb
    spec:
      containers:
      - name: riffledb
        image: riffledb/riffledb:latest
        ports:
        - containerPort: 5433
        env:
        - name: RIFFLEDB_NODE_ID
          valueFrom:
            fieldRef:
              fieldPath: metadata.name
        - name: RIFFLEDB_PEERS
          value: "riffledb-0,riffledb-1,riffledb-2"
        volumeMounts:
        - name: data
          mountPath: /data
  volumeClaimTemplates:
  - metadata:
      name: data
    spec:
      accessModes: ["ReadWriteOnce"]
      resources:
        requests:
          storage: 100Gi
```

## Configuration

### Environment Variables

| Variable | Description | Default |
|----------|-------------|---------|
| `RIFFLEDB_DATA_DIR` | Data directory | `./data` |
| `RIFFLEDB_BIND` | Bind address | `0.0.0.0:5433` |
| `RIFFLEDB_NODE_ID` | Unique node ID | `1` |
| `RIFFLEDB_PEERS` | Comma-separated peer IDs | `1` |
| `RIFFLEDB_LOG_LEVEL` | Log level (trace/debug/info/warn/error) | `info` |
| `RIFFLEDB_MAX_CONNECTIONS` | Max concurrent connections | `1000` |

### Configuration File

Create `riffledb.toml`:

```toml
[server]
bind = "0.0.0.0:5433"
max_connections = 1000
auth_method = "scram-sha-256"

[storage]
data_dir = "/data"
rocksdb = { max_background_jobs = 4, write_buffer_size = "64MB" }

[raft]
election_timeout_min = 150
election_timeout_max = 300
heartbeat_interval = 50
snapshot_interval = 10000

[cluster]
shard_count = 100
replication_factor = 3
rebalance_interval = 300

[metrics]
enabled = true
port = 9090

[tracing]
enabled = true
jaeger_endpoint = "http://jaeger:14268/api/traces"
```

## Monitoring

### Prometheus Metrics

Key metrics to monitor:

| Metric | Description | Alert Threshold |
|--------|-------------|-----------------|
| `riffledb_up` | Node health | `== 0` |
| `riffledb_connections_active` | Active connections | `> 800` |
| `riffledb_query_latency_p99` | P99 query latency | `> 100ms` |
| `riffledb_raft_leader_changes` | Leadership changes | `> 5/min` |
| `riffledb_storage_disk_usage` | Disk usage | `> 80%` |
| `riffledb_replication_lag` | Replication lag | `> 1s` |
| `riffledb_shard_moves` | Active shard moves | `> 3` |

### Grafana Dashboards

Import the provided dashboard from `docs/grafana-dashboard.json`.

### Health Checks

```bash
# Liveness
curl -f http://localhost:5433/health/live

# Readiness
curl -f http://localhost:5433/health/ready

# PGWire health
pg_isready -h localhost -p 5433
```

## Backup & Restore

### Point-in-Time Recovery

```bash
# Create base backup
riffledb-backup create --base --output /backups/base-$(date +%Y%m%d)

# Create incremental backup
riffledb-backup create --incremental --since LSN_12345 --output /backups/inc-$(date +%Y%m%d)

# Restore to point in time
riffledb-backup restore --base /backups/base-20240101 --incremental /backups/inc-20240102 --target-time "2024-01-02 15:30:00"
```

### Logical Backup (pg_dump compatible)

```bash
pg_dump -h localhost -p 5433 -U postgres dbname > dump.sql
pg_restore -h localhost -p 5433 -U postgres -d dbname dump.sql
```

## Scaling

### Adding Nodes

1. Start new node with existing peer list
2. Node joins Raft groups as learner
3. After catch-up, promoted to voter
4. Rebalancer automatically redistributes shards

### Removing Nodes

1. Mark node for removal: `riffledb-admin remove-node <node_id>`
2. Rebalancer moves shards off node
3. Node leaves Raft groups
4. Shutdown node

### Rebalancing

Automatic rebalancing runs every 5 minutes. Manual trigger:

```bash
riffledb-admin rebalance --shard <shard_id> --to <node_id>
```

## Troubleshooting

### Common Issues

#### High Latency

1. Check `riffledb_query_latency_p99` metric
2. Check for slow queries: `SELECT * FROM pg_stat_statements ORDER BY mean_time DESC LIMIT 10`
3. Check disk I/O: `iostat -x 1`
4. Check for lock contention: `SELECT * FROM pg_locks WHERE NOT granted`

#### Replication Lag

1. Check `riffledb_replication_lag` metric
2. Check network between nodes
3. Check disk I/O on follower
4. Check for long-running transactions on leader

#### Out of Memory

1. Check RocksDB block cache size
2. Reduce `write_buffer_size` and `max_write_buffer_number`
3. Check for memory leaks in application

#### Node Won't Start

1. Check logs: `docker logs riffledb-1`
2. Verify data directory permissions
3. Check for RocksDB corruption: `rocksdb_checker --db /data`
4. Try recovery mode: `riffledb --recover`

### Log Analysis

```bash
# View recent errors
docker logs riffledb-1 2>&1 | grep -i error | tail -20

# Follow logs
docker logs -f riffledb-1

# Export for analysis
docker logs riffledb-1 2>&1 | gzip > riffledb-1-$(date +%Y%m%d).log.gz
```

## Maintenance

### Routine Tasks

| Task | Frequency | Command |
|------|-----------|---------|
| Vacuum/GC | Daily | `riffledb-admin vacuum` |
| Statistics update | Daily | `riffledb-admin analyze` |
| Backup | Daily | `riffledb-backup create --base` |
| Log rotation | Weekly | Configure logrotate |
| Index rebuild | Monthly | `REINDEX DATABASE` |

### Upgrading

1. Read release notes for breaking changes
2. Test in staging environment
3. Rolling upgrade (one node at a time)
4. Monitor metrics during upgrade
5. Run `ANALYZE` after upgrade

## Security

### Authentication

Configure in `riffledb.toml`:

```toml
[server]
auth_method = "scram-sha-256"  # or "md5", "password", "trust"

[ssl]
enabled = true
cert_file = "/etc/riffledb/server.crt"
key_file = "/etc/riffledb/server.key"
ca_file = "/etc/riffledb/ca.crt"
```

### Network Security

- Use TLS for all connections
- Restrict access with firewall rules
- Use separate network for cluster communication
- Rotate certificates regularly

### Auditing

Enable query logging:

```toml
[audit]
enabled = true
log_connections = true
log_disconnections = true
log_statements = "all"  # or "ddl", "mod", "none"
```