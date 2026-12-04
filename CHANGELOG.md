# Changelog

All notable changes to this project are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [2.1.0] - 2026-12-03

### Added

- Direct 3-scan GC pipeline (`--scan-gc`): scans the RocksDB checkpoint in
  place, with no intermediate export file and ~100 GB less scratch I/O.
- Compact 12-byte KeyIndex (24-bit prefix table + 12-byte suffix) with a
  collision abort guard; ~62.5% less index RAM than full 32-byte keys.
- In-memory CSR graph construction and BFS over the state trie.
- Zero-copy Bencodex trie parser and in-RAM closure verification.
- `--checkpoint-dir` to place live checkpoints on a separate disk.
- `--export-dir` to redirect export-based GC scratch files.
- `NC_GRAPH_THREADS` to limit graph-read concurrency on HDDs.
- Output path guard: `--output`, `--output-dir`, `--checkpoint-dir`, and
  `--export-dir` are rejected when they resolve inside the source directory.
- CI workflow (`cargo fmt --check`, `cargo clippy -D warnings`, `cargo test`).
- Linux release workflow (x86_64 + aarch64) publishing `SHA256SUMS.txt`.
- `SECURITY.md` with operational safety rules and private reporting.
- `CHANGELOG.md`.

### Changed

- `--epoch-limit` now also bounds checkpoint linking, skipping old epochs.
- Missing-child errors during trie verification are fatal only for FullNode and
  ShortNode shapes.
- Dependencies updated (`cargo update`) and audited (`cargo audit`).
- Whole codebase formatted with `rustfmt`; `clippy -D warnings` is clean.

### Fixed

- Chain tip is read through a secondary catch-up so WAL-only blocks are seen.
- Live checkpoints sync WAL logs and handle unindexed tip blocks.
- Offline `--prune` swaps `states_gc` into `states` with rollback protection.
- Explicit `--epoch-limit` is respected in partition mode.
- `bencodex-rs` git dependency resolves on fresh clones.
- CI and local builds fetch the `bencodex-rs` `spec` submodule over HTTPS
  instead of SSH (`url.insteadOf` rewrite).

## [2.0.0] - 2026-07-10

### Changed

- Snapshot engine is now 100% Rust; the C# bridge artifacts were removed.
- Live snapshots use RocksDB secondary-mode checkpoints.
- Partition mode produces separate `partition/` and `state/` archives plus
  metadata JSON.

## [1.0.0] - 2026-04-15

### Added

- First production release: live snapshots and the two-pass hardlink fix.
- Pruner source code included in the repository.

## [0.1.0] - 2026-03-25

### Added

- Initial release: portable `nc-snapshot` with epoch-based archive naming.

[2.1.0]: https://github.com/trincaxt/nc-snapshot/compare/v2.0.0...v2.1.0
[2.0.0]: https://github.com/trincaxt/nc-snapshot/compare/v1.0.0...v2.0.0
[1.0.0]: https://github.com/trincaxt/nc-snapshot/compare/v0.1.0...v1.0.0
[0.1.0]: https://github.com/trincaxt/nc-snapshot/releases/tag/v0.1.0
