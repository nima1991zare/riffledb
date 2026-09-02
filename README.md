# RiffleDB

[![Build Status](https://github.com/riffledb/riffledb/workflows/CI/badge.svg)](https://github.com/riffledb/riffledb/actions)
[![Crates.io](https://img.shields.io/crates/v/riffledb.svg)](https://crates.io/crates/riffledb)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Discord](https://img.shields.io/discord/123456789?label=Discord)](https://discord.gg/riffledb)

**RiffleDB** is a production-grade, horizontally-scalable SQL database with strong consistency (Raft), MVCC, cost-based optimizer, and PostgreSQL wire compatibility — usable as a drop-in replacement for PostgreSQL in sharded workloads.

## Features

- **PostgreSQL Wire Compatible** — Works with `psql`, `pgAdmin`, ORMs, and existing PostgreSQL tools
- **Strong Consistency** — Raft consensus with linearizable reads and writes
- **MVCC** — Snapshot isolation with no reader-writer blocking
- **Cost-Based Optimizer** — Join ordering, index selection, statistics-based planning
- **Horizontal Sharding** — Hash and range partitioning with automatic rebalancing
- **Distributed Transactions** — 2PC for cross-shard ACID transactions
- **SQL:2016 Core** — DDL, DML, window functions, CTEs, JSONB support

## Quick Start

### Using Docker

```bash
# Single node
docker run -d -p 5433:5433 -v riffledb-data:/data riffledb/riffledb:latest

# Connect with psql
psql -h localhost -p 5433 -U postgres

# Three-node cluster
cd docker && docker-compose up -d
```

### From Source

```bash
git clone https://github.com/riffledb/riffledb.git
cd riffledb
cargo build --release --workspace
./target/release/riffledb --data-dir ./data --bind 0.0.0.0:5433
```

## Architecture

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
└───────────────┘ └───────────────┘ └───────────────┘
```

## Documentation

- [Architecture](docs/architecture.md) - System design and data flow
- [Operations Guide](docs/operations.md) - Deployment, monitoring, maintenance
- [Contributing](docs/contributing.md) - Development workflow and guidelines
- [Protocol Extensions](docs/protocol.md) - PGWire extensions

## Performance Targets

| Metric | Target |
|--------|--------|
| TPC-C | 50k tpmC on 10 nodes |
| Single-shard latency (p99) | < 10ms |
| Cross-shard latency (p99) | < 50ms |
| Failover time | < 3s |
| Rebalance (1TB/shard) | < 10min |
| SQL Coverage | 95% of pg_statements |

## Project Structure

```
riffledb/
├── crates/
│   ├── riffle-sql/       # Parser, analyzer, planner, optimizer
│   ├── riffle-storage/   # RocksDB, MVCC, tuple codec
│   ├── riffle-raft/      # Raft consensus, log, snapshots
│   ├── riffle-gateway/   # PGWire server
│   ├── riffle-cluster/   # Sharding, 2PC, rebalancing
│   ├── riffle-catalog/   # System tables, statistics
│   └── riffle-test/      # Jepsen, chaos, benchmarks
├── benchmarks/           # TPC-C, YCSB, custom workloads
├── docker/               # Dockerfile, docker-compose
├── docs/                 # Architecture, operations, contributing
└── .github/workflows/    # CI/CD
```

## Roadmap

### v1.0 (Current)
- [x] PGWire protocol
- [x] Raft consensus
- [x] MVCC with snapshot isolation
- [x] Cost-based optimizer (heuristic)
- [x] Hash/range sharding
- [x] Distributed 2PC transactions
- [x] SQL:2016 core support

### v1.1
- [ ] Full cost-based optimizer (DPHYP join enumeration)
- [ ] Backup/restore (PITR)
- [ ] Prometheus metrics + Grafana dashboards
- [ ] OpenTelemetry tracing
- [ ] Automated benchmarking

### v2.0 (Stretch)
- [ ] Vector search (HNSW)
- [ ] Change Data Capture
- [ ] Serverless mode
- [ ] Geospatial (PostGIS compatible)
- [ ] Time travel queries

## Community

- **GitHub Discussions**: [github.com/riffledb/riffledb/discussions](https://github.com/riffledb/riffledb/discussions)
- **Discord**: [discord.gg/riffledb](https://discord.gg/riffledb)
- **Twitter**: [@riffledb](https://twitter.com/riffledb)

## License

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE) for details.

## Acknowledgments

RiffleDB stands on the shoulders of giants:
- [CockroachDB](https://github.com/cockroachdb/cockroach) - Distributed SQL architecture
- [TiKV](https://github.com/tikv/tikv) - Raft + RocksDB implementation
- [RisingWave](https://github.com/risingwavelabs/risingwave) - Streaming SQL engine
- [Materialize](https://github.com/MaterializeInc/materialize) - Incremental view maintenance
- [Neon](https://github.com/neondatabase/neon) - Serverless PostgreSQL

And the foundational papers:
- **Raft** (Ongaro & Ousterhout)
- **Spanner** (Corbett et al.)
- **Calvin** (Thomson et al.)
- **Percolator** (Peng et al.)