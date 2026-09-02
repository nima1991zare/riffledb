# Contributing to RiffleDB

Thank you for your interest in contributing to RiffleDB! This document provides guidelines for contributing.

## Code of Conduct

This project adheres to the Contributor Covenant Code of Conduct. By participating, you are expected to uphold this code.

## Getting Started

### Prerequisites

- Rust 1.79+
- RocksDB development libraries
- Protocol Buffers compiler (protoc)
- Clang/LLD (for optimized builds)

### Building

```bash
# Clone the repository
git clone https://github.com/riffledb/riffledb.git
cd riffledb

# Build all crates
cargo build --workspace --release

# Run tests
cargo test --workspace

# Run benchmarks
cargo bench --workspace
```

### Development Workflow

1. Fork the repository
2. Create a feature branch: `git checkout -b feature/my-feature`
3. Make your changes
4. Ensure all tests pass: `cargo test --workspace`
5. Run formatting: `cargo fmt --all`
6. Run clippy: `cargo clippy --workspace -- -D warnings`
7. Submit a pull request

## Code Style

- Follow Rust standard style (enforced by `rustfmt`)
- Use `clippy` lints (configured in `Cargo.toml`)
- Document public APIs with `///` comments
- Keep functions small and focused
- Use meaningful variable names

## Pull Request Process

1. Ensure your PR passes CI (tests, fmt, clippy, deny, audit)
2. Update documentation if needed
3. Add tests for new functionality
4. Reference any related issues
5. Request review from maintainers

## Issue Labels

- `good first issue` - Good for newcomers
- `help wanted` - Community help needed
- `bug` - Something isn't working
- `enhancement` - New feature or improvement
- `documentation` - Documentation updates needed
- `performance` - Performance-related work

## Testing

### Unit Tests

```bash
cargo test --workspace --lib
```

### Integration Tests

```bash
cargo test --workspace --test integration
```

### Chaos Tests

```bash
cargo test --workspace --test chaos
```

### Jepsen-style Tests

```bash
cargo test --workspace --test jepsen
```

## Benchmarking

```bash
cargo bench --workspace
```

Results are stored in `benchmarks/results/`.

## Release Process

1. Maintainers prepare release notes
2. Version bump in `Cargo.toml` (workspace)
3. Tag release: `git tag vX.Y.Z`
4. GitHub Actions builds and publishes artifacts
5. Docker images published to GHCR
6. Documentation deployed to GitHub Pages

## Community

- GitHub Discussions: Questions and ideas
- Discord: Real-time chat (link in repo description)
- Mailing list: announce@riffledb.org

## License

By contributing, you agree that your contributions will be licensed under the Apache-2.0 License.