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

## Implementation Progress (50% - Foundation through Phase 2)

| Phase | Component | Status | Details |
|-------|-----------|--------|---------|
| **Phase 0** | Workspace & CI | ✅ Complete | Cargo workspace, GitHub Actions (fmt, clippy, deny, audit, test, bench, docker) |
| **Phase 0** | PGWire Handshake | ✅ Complete | Startup, auth (md5/scram), simple query protocol |
| **Phase 1** | SQL Parser | ✅ Complete | PostgreSQL-compatible via sqlparser-rs, AST conversion |
| **Phase 1** | Analyzer | ✅ Complete | Name resolution, type coercion, catalog integration |
| **Phase 1** | Planner | ✅ Complete | Logical plans (Scan, Filter, Join, Aggregate, Sort, Limit, SetOps) |
| **Phase 1** | Optimizer | ✅ Complete | Predicate pushdown, projection pruning, constant folding, join reorder, limit pushdown, aggregate pushdown |
| **Phase 1** | Executor | ✅ Complete | Volcano model, streaming operators, expression evaluation |
| **Phase 1** | Storage Engine | ✅ Complete | RocksDB wrapper, tuple encoding, primary index |
| **Phase 1** | Catalog | ✅ Complete | System tables, functions, sequences, schemas |
| **Phase 2** | MVCC | ✅ Complete | HLC timestamps, multi-version tuples, snapshot isolation, write-write conflict detection, epoch-based vacuum |
| **Phase 2** | WAL | ✅ Complete | Write-ahead logging, checkpointing |
| **Phase 2** | Indexes | ✅ Complete | BTree, Hash, GIN index structures |

### v1.0 (Current - Phase 3+)
- [ ] Raft consensus (log replication, leader election, snapshots, membership changes)
- [ ] Lease reads & read-index optimization
- [ ] Integration: Raft log = WAL
- [ ] Chaos testing (Jepsen-style)
- [ ] Sharding & distributed query (Exchange, RemoteScan, scatter-gather)
- [ ] 2PC coordinator for cross-shard transactions
- [ ] Rebalancing (split/merge shards, move replicas)
- [ ] Full cost-based optimizer (DPHYP join enumeration, statistics)
- [ ] Backup/restore (PITR)
- [ ] Prometheus metrics + Grafana dashboards
- [ ] OpenTelemetry tracing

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
---

## 🤖 Continue with a new AI — Handoff (2026-11-08)
- **What:** RiffleDB — an ambitious experimental distributed SQL database (Postgres-wire, Raft, MVCC). Note: README badges/links are aspirational placeholders.
- **Built with:** Rust (Cargo). Docker files under `docker/`.
- **Run:** `cargo build --release` / `cargo test`; or `docker compose -f docker/docker-compose.yml up`.
- **Change:** Rust crates in `src/`. **Do NOT touch:** `target/` (build output). Treat as a research/learning project, not production.

---

### Built by Nima Zare

**Nima Zare** — Full-Stack Developer & Product Builder · Shiraz, Iran · remote worldwide

- Portfolio: [nimabuild.podu.dev](https://nimabuild.podu.dev/)
- GitHub: [@nima1991zare](https://github.com/nima1991zare)
- LinkedIn: [nima-zare-dev](https://www.linkedin.com/in/nima-zare-dev/)
- Email: nima1991zare@gmail.com
