# RiffleDB Architecture

## Overview

RiffleDB is a horizontally-scalable, PostgreSQL wire-compatible distributed SQL database built on Raft consensus, MVCC, and a cost-based optimizer.

## System Architecture

```
┌─────────────┐ ┌─────────────┐ ┌─────────────┐
│  Gateway 1  │ │  Gateway 2  │ │  Gateway N  │  (Stateless, PGWire)
│ (Parser,    │ │ (Parser,    │ │ (Parser,    │
│  Planner,   │ │  Planner,   │ │  Planner,   │
│  Optimizer) │ │  Optimizer) │ │  Optimizer) │
└──────┬──────┘ └──────┬──────┘ └──────┬──────┘
       │               │               │
       └───────────────┼───────────────┘
                       ▼
            ┌────────────────────────┐
            │     Shard Router       │  (Consistent Hash / Range)
            │  + Transaction Coord   │
            └───────────┬────────────┘
                        │
       ┌────────────────┼────────────────┐
       ▼                ▼                ▼
┌───────────────┐ ┌───────────────┐ ┌───────────────┐
│    Shard 1    │ │    Shard 2    │ │   Shard N     │
│  (Raft Group) │ │  (Raft Group) │ │  (Raft Group) │
│ ┌─────────┐   │ │ ┌─────────┐   │ │ ┌─────────┐   │
│ │ Leader  │   │ │ │ Leader  │   │ │ │ Leader  │   │
│ │Follower │   │ │ │Follower │   │ │ │Follower │   │
│ │Follower │   │ │ │Follower │   │ │ │Follower │   │
│ └─────────┘   │ │ └─────────┘   │ │ └─────────┘   │
└───────────────┘ └───────────────┘ └───────────────┘
```

## Component Details

### Gateway Layer (Stateless)

- **Parser**: PostgreSQL-compatible SQL parser using `sqlparser-rs`
- **Analyzer**: Name resolution, type coercion, permission checks
- **Planner**: Logical plan generation (Scan, Filter, Join, Aggregate, Sort, Limit)
- **Optimizer**: Cost-based optimization (predicate pushdown, projection pruning, join reordering, limit pushdown)
- **Executor Interface**: Plan → Distributed physical plan with Exchange/RemoteScan nodes

### Storage Engine (Per Shard)

- **LSM Tree**: RocksDB embedded - WAL, memtable, SSTables, compaction
- **MVCC**: Multi-version timestamps (HLC), GC via epoch-based vacuum
- **Indexes**: B+Tree (primary), LSM secondary, GIN for JSONB
- **Tuple Format**: Heap tuples + toast for large values

### Raft Consensus (Per Shard Group)

- **Log Replication**: Leader appends, followers ack, commit on quorum
- **Leader Election**: Pre-vote, randomized timeouts, lease reads
- **Membership Changes**: Joint consensus (enter/leave), snapshot transfer
- **Snapshotting**: Periodic RocksDB checkpoint + Raft log truncation
- **Read Optimization**: Lease reads, follower reads with bounded staleness

### Sharding & Routing

- **Partitioning**: Hash (default) + Range (ordered scans)
- **Shard Map**: Stored in meta-shard (Raft group 0), versioned
- **Rebalancing**: Split/merge shards, move replicas, online - no downtime
- **Transaction Routing**: Single-shard = local; Multi-shard = 2PC coordinator

### Distributed Transactions

- **2PC**: Coordinator writes prepare → participants persist prepare → coordinator commits
- **Isolation**: Serializable via SSI (Serializable Snapshot Isolation)
- **Deadlock Detection**: Wait-for graph, per-shard + global

## Data Flow

### Read Path (Single Shard)
1. Client sends query via PGWire
2. Gateway parses, analyzes, plans, optimizes
3. Router determines target shard
4. Gateway forwards to shard leader
5. Shard leader serves from MVCC snapshot (lease read)
6. Results streamed back to client

### Write Path (Single Shard)
1. Client sends INSERT/UPDATE/DELETE
2. Gateway plans, determines target shard
3. Request forwarded to shard leader
4. Leader appends to Raft log, replicates to quorum
5. On commit, applies to MVCC storage
6. Acknowledgment returned to client

### Cross-Shard Transaction
1. Gateway detects multi-shard transaction
2. Transaction coordinator starts 2PC
3. Prepare phase: all participants persist prepare records
4. Commit phase: coordinator writes commit, participants commit
5. Results returned to client

## Consistency Model

- **Single Shard**: Linearizable (Raft + lease reads)
- **Cross-Shard**: Serializable (2PC + SSI)
- **Read Replicas**: Bounded staleness (configurable)

## Failure Handling

- **Leader Failure**: Raft election (< 3s typical)
- **Follower Failure**: Catch-up via log replication
- **Network Partition**: Majority partition continues, minority steps down
- **Node Restart**: Replay Raft log, catch up from leader
- **Disk Failure**: Replicate from healthy replicas

## Performance Characteristics

| Operation | Latency (p99) | Throughput |
|-----------|---------------|------------|
| Single-shard read | < 1ms | 100k QPS/node |
| Single-shard write | < 5ms | 50k QPS/node |
| Cross-shard read | < 10ms | 20k QPS/node |
| Cross-shard write | < 50ms | 10k QPS/node |
| Failover | < 3s | - |
| Rebalance (1TB) | < 10min | - |

## Configuration

Key configuration options:

```toml
[storage]
data_dir = "/data"
rocksdb_max_background_jobs = 4
rocksdb_write_buffer_size = "64MB"

[raft]
election_timeout_min = 150
election_timeout_max = 300
heartbeat_interval = 50
snapshot_interval = 10000

[cluster]
shard_count = 100
replication_factor = 3
rebalance_interval = 300
```