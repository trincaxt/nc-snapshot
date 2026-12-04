# ⚡ nc-snapshot

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![XERJ Corpus Hub contributor](https://hub.xerj.org/contributors/trincaxt/badge.svg)](https://hub.xerj.org/contributors/trincaxt)

A high-performance snapshot engine for the **Nine Chronicles** blockchain. `nc-snapshot` generates consistent live snapshots from running nodes using a Rust-based State Trie Garbage Collection pipeline, multi-threaded archive generation, and official Libplanet validation.

---

## 📊 Benchmark — Real Production Run (Odin Mainnet)

Measured on a live Odin validator node while it kept producing blocks: no downtime, no database copy, no scratch export file.

| Test environment | |
| :--- | :--- |
| **CPU** | AMD Ryzen 7 5700G (8c/16t) |
| **RAM** | 32 GB |
| **Disk** | Kingston NVMe Gen4 (source) · RAID0 NVMe (archive target) |
| **State store** | 342,424,550 trie nodes · 1,120,795,084 edges · 72.69 GiB |
| **Chain** | Odin, tip block #20409105, `--epoch-limit 20772` |
| **Command** | `nc-snapshot create --live --prune --scan-gc --mode partition --epoch-limit 20772` |

| Phase | NineChronicles.Snapshot (C#/.NET, forked) | nc-snapshot (Rust, `--scan-gc`) | Speedup |
| :--- | ---: | ---: | ---: |
| Scan 1 — keys → compact KeyIndex | 77.6 min | **223.6 s** · 1.53M keys/s · 4.18 GB RAM | **20.8×** |
| Scan 2 — values → CSR graph | 195.2 min\* | **265.1 s** · 1.12B edges · 7.22 GB RAM | **44.2×** |
| BFS — 33 trie levels | \*included in Scan 2 | **7.4 s** · 46.2M nodes/s | — |
| Scan 3 — prune & bulk write | 67.9 min | **256.8 s** · 68.9M live nodes | **15.9×** |
| **State GC total** | **340.7 min (5.7 h)** | **12.6 min** | **27×** |
| Scratch disk I/O | ~100 GB | **0 GB** | eliminated |
| **Full run (GC + archives)** | **392.4 min (~6h 32m)** | **22.4 min** | **17.5×** |

**Result:** 342.4M → 68.9M nodes — **273.5M dead trie nodes (79.9%) removed** without stopping consensus. The same run also produced a partition archive in 30.1 s (2.13 → 1.19 GiB) and a state archive in 9.3 min (72.69 → 60.24 GiB).

> **Fair-comparison note:** the C# baseline ran on a Ryzen 5 2400G over a 226.9M-node store; the Rust run on a Ryzen 7 5700G over 342.4M nodes (more garbage, more work). Both converge to the same reachable live set — C# kept 66.24M nodes, Rust 68.91M (the chain progressed between runs). This is the same live workflow on commodity hardware, not a controlled same-machine benchmark. Raw logs: [run 1](docs/production-run.md) · [run 2](docs/production-run2.md).

---

## 🚀 Highlights

- **Live snapshots** without stopping the node
- **🦀 100% Native Rust engine** — zero .NET/C# runtime dependencies
- **⚡ Direct 3-Scan GC Pipeline (`--scan-gc`)** — zero intermediate export file, saving ~70–100 GB of scratch disk I/O
- **🎯 Compact 12-Byte KeyIndex** — reduces index RAM footprint by 62.5% (saving ~7 GB on large states) with mathematical collision detection ($10^{-19}$ probability)
- **🧠 In-Memory CSR Graph Traversal** — 33 levels of BFS traversing 1.12 BILLION edges in **7.4 seconds**
- **🌳 State Trie Garbage Collection** — prunes up to **80% of unreachable historical state**
- **💾 RocksDB secondary mode checkpoints** — instant, consistent, memtable-aware
- **📦 Multi-threaded** Zstandard compression & **🔐 BLAKE3** manifests
- **🔄 Production-proven** on the Nine Chronicles Odin network (up to **342M+ nodes processed in 12.6 min**)

---

## ❓ Why?

Long-running Nine Chronicles nodes accumulate millions of unreachable trie nodes inside the state database. The official snapshot workflow preserves these nodes during snapshot generation.

`nc-snapshot` introduces an additional garbage-collection stage before archive creation, producing smaller snapshots while remaining fully compatible with the official ecosystem.

---

## 🧬 Architecture Evolution

The GC concept was first validated on a forked `NineChronicles.Snapshot` in C#, then rewritten in Rust across three architectural generations:

| Generation | Architecture | Scratch disk | State GC total |
| :--- | :--- | ---: | ---: |
| C# fork | Export → BFS → Prune → C# validation | ~100 GB | 340.7 min |
| Rust v1 | Fixpoint BFS, no key→offset index | ~85 GB | ~46 min |
| Rust v2 | CSR graph + on-disk export file | ~70 GB | ~17.5 min |
| Rust v3 | Direct 3-scan on RocksDB (`--scan-gc`) | **0 GB** | **12.6 min** |

> **Correctness equivalence:** every generation produces the same reachable live-node set, bit for bit. v3 reads the RocksDB iterator directly, so the 100 GB scratch export disappears entirely.

---

## ⚙️ Install

### Requirements

- Rust 1.75+
- Linux x86_64
- Git
- A Nine Chronicles blockchain directory (e.g. `~/9c-blockchain`)

### Clone

```bash
git clone --recurse-submodules https://github.com/trincaxt/nc-snapshot.git
cd nc-snapshot
```

> If you already cloned the repository without submodules:

```bash
git submodule update --init --recursive
```

### Build

> `bencodex-rs` declares its `spec` submodule over SSH. Without a GitHub SSH key, rewrite it to HTTPS once:

```bash
git config --global url."https://github.com/".insteadOf "git@github.com:"
```

```bash
cargo build --release
```

Binary:

```text
./target/release/nc-snapshot
```

### Prebuilt Linux binaries

No Rust toolchain needed on the node. Download the archive for your architecture
from [Releases](https://github.com/trincaxt/nc-snapshot/releases), verify it, and
extract:

```bash
curl -LO https://github.com/trincaxt/nc-snapshot/releases/latest/download/nc-snapshot-x86_64-unknown-linux-gnu.tar.gz
curl -LO https://github.com/trincaxt/nc-snapshot/releases/latest/download/SHA256SUMS.txt
sha256sum -c SHA256SUMS.txt
tar -xzf nc-snapshot-x86_64-unknown-linux-gnu.tar.gz
./nc-snapshot-x86_64-unknown-linux-gnu --version
```

The release binaries are dynamically linked against glibc (Ubuntu 22.04+).

## ⚠️ Before You Prune

`--prune` deletes every state-trie node that is not reachable from the tip.
Treat it like a database migration:

1. **Stop `NineChronicles.Headless`** before an offline prune. To keep the node
   online, use `--live` — the tool then works on a RocksDB secondary checkpoint
   and never writes to the live store.
2. **Back up `states/`** (or the whole `9c-blockchain/`) to another disk before
   the first run.
3. **Keep outputs outside the blockchain directory.** `--output`,
   `--output-dir`, `--checkpoint-dir`, and `--export-dir` are rejected if they
   resolve inside `-s`, including through `..` or symlinks.
4. **Verify before restoring:** `nc-snapshot verify <archive>` and keep the
   `.blake3` manifest.

See [SECURITY.md](./SECURITY.md) for the full operational policy.

## 🛠️ Usage

> Use `--output-dir` to auto-name the archive by epoch. Use `-o` only for a fixed filename.


### Live partition/base snapshot (with Direct 3-Scan GC)

```bash
./target/release/nc-snapshot create \
  --live --prune --scan-gc \
  --mode partition \
  --apv "<APV>" \
  -s ~/9c-blockchain \
  --output-dir ~/snapshots \
  --level 3 \
  --epoch-validate <N> \
  --epoch-limit <N>
```

### Benchmark RocksDB scan throughput without modifying anything

```bash
./target/release/examples/scan_bench ~/9c-blockchain/states
```

### Verify integrity

```bash
./target/release/nc-snapshot verify ~/snapshots/state/state_latest.tar.zst
```

### Restore

```bash
# Partition first, then state on top
tar -I zstd -xf ~/snapshots/partition/snapshot-XXXXX-XXXXX.tar.zst -C ~/9c-blockchain/
tar -I zstd -xf ~/snapshots/state/state_latest.tar.zst -C ~/9c-blockchain/
```

### Key Flags

| Flag | Meaning |
| :--- | :--- |
| `--scan-gc` | **Direct 3-scan GC on RocksDB** — zero scratch files, ~6–13 min depending on store size (~10 GB RAM) |
| `--live` | Snapshot without stopping the node (uses secondary checkpoints) |
| `--prune` | Run State Trie GC before archiving (removes historical unreferenced state) |
| `--export-dir <DIR>` | Custom disk directory for temporary GC scratch files (when running without `--scan-gc`) |
| `--checkpoint-dir <DIR>`| Custom directory for RocksDB live checkpoints (defaults to same filesystem) |
| `--mode` | `state` \| `partition` \| `full` |
| `--level` | Zstd level 1–19 (3 recommended for optimal speed vs ratio) |
| `--epoch-validate <N>` | Only link and checkpoint epochs ≥ N |
| `--epoch-limit <N>` | Only archive epochs ≥ N (incremental partition) |
| `--block-before <N>` | Tip offset for live consistency (default: 1) |

---

## 🔄 Pipelines

`nc-snapshot` supports two state pruning engines depending on available hardware:

### 1. Direct 3-Scan Pipeline (`--scan-gc`) — *Recommended*
Operates directly against the RocksDB secondary checkpoint without generating any intermediate export file (~100 GB disk I/O eliminated):

```
Live RocksDB Checkpoint (Source)
      │
      ├──► Scan 1: Sequential Keys (1.5M keys/s)  ──► KeyIndex in RAM (12 B/key)
      │
      ├──► Scan 2: Parallel Values (Rayon)        ──► CSR Graph in RAM (4 B/edge)
      │                                                     │
      │                                              In-Memory BFS (7.4s)
      │                                                     │
      │                                                     ▼
      └──► Scan 3: Filtered Bulk Write ◄──────────── LiveSet (1 bit/node)
                  │
                  ▼
          states_gc/ (Compacted RocksDB, Libplanet format_version 5)
```

### 2. Export-based Pipeline (Low RAM)
For memory-constrained environments (<8 GB RAM), streams keys/values into `states_export.bin` on disk (optionally redirected via `--export-dir` to an external NVMe or HDD), builds an indexed CSR graph, and copies live nodes.

---

## ⚡ Additional Run

**152.4M-node store, 55.0% pruned:** 6.1 min total — Scan 1 107.9 s (1.41M keys/s), Scan 2 126.9 s (393M edges), in-memory BFS **3.5 s**, Scan 3 130.4 s. Same `--scan-gc` pipeline, ~10 GB RAM.

The 342.4M-node production run is summarized in the benchmark at the top of this README.

---

## 🔬 Deep Dive: Compact 12-Byte KeyIndex (Memory Innovation)

In state tries with 340M+ nodes, storing standard 32-byte SHA-256 keys in memory requires **~11 GB of RAM** just for the index.

`nc-snapshot` introduces a **Compact 12-Byte KeyIndex** with mathematical safety guarantees:
- **Prefix Table ($2^{24}$ buckets):** The first 3 bytes (24 bits) determine the prefix bucket in a 64 MB table.
- **Suffix Storage (12 bytes):** Only bytes 3..15 are stored in RAM.
- **Total Key Entropy:** 15 bytes = **120 bits of entropy**.
- **Collision Probability:** For $N = 342 \times 10^6$ nodes, the probability of two keys sharing 15 bytes is $P \approx \frac{N^2}{2 \times 2^{120}} \approx 4.4 \times 10^{-20}$ (astronomically negligible).
- **Safety Abort Guard:** If two distinct keys ever collide on the first 15 bytes, the index detects it during Scan 1 and safely aborts before any state modification.
- **Result:** Slashes index memory consumption by **62.5% (saving ~7 GB RAM)**, enabling live GC on commodity 16 GB–32 GB systems.

---

## 🌐 Beyond Nine Chronicles: Universal Blockchain State Pruning

> ### 💡 Web3 Infrastructure & DoraHacks Vision
> 
> **The State Bloat Crisis:** Virtually all high-throughput blockchains relying on Merkle Tries, Merkle-Patricia Trees (EVM/Geth/Besu), or IAVL trees (Cosmos SDK) backed by LSM-tree stores (RocksDB / Pebble) face compounding state bloat. As historical modifications accumulate, state databases balloon to terabytes, slowing down validators, making node synchronization painful, and centralizing networks around specialized RPC providers.
> 
> **How nc-snapshot solves this:**
> 1. **Zero-Downtime Secondary Catch-Up:** Leveraging RocksDB's secondary read-only instance mode catches up with primary memtables in milliseconds without holding write locks.
> 2. **Cache-Oblivious Key Bucketing:** 3-byte prefix bucketing ($2^{24}$ buckets) enables binary search in small L3 cache windows, achieving **1.4+ million key lookups/sec** in RAM.
> 3. **CSR (Compressed Sparse Row) Trie Representation:** Flattens 400M+ trie references into linear 32-bit arrays, eliminating pointers and memory fragmentation.
> 4. **Hardware Democratization:** Pruning 152 million blockchain state nodes in **6 minutes on a consumer Ryzen APU** demonstrates that state garbage collection does not require multi-thousand dollar cloud instances.
> 
> This architecture can serve as an open-source blueprint for state pruning engines across any RocksDB-backed decentralized ledger.

---

## 🧠 Fixpoint BFS

The garbage collector walks the state trie from the tip state root and marks every reachable node. Instead of one full file scan per trie level (~33 scans), nc-snapshot keeps a single mutable working set and lets children discovered mid-scan be resolved in the same sequential pass. Because trie nodes are content-addressed (randomly ordered on disk), roughly half of each node's children lie ahead of it in the file and are captured for free.

This converges to the full live set in a bounded number of passes using only sequential I/O and a low, RAM-friendly footprint. No key→offset index is held in memory.

**Observed convergence (live nodes found, cumulative):**

| Pass | Cumulative Live Nodes |
| :---: | ---: |
| 6 | 64,346 |
| 9 | 8,422,926 |
| 11 | 39,348,095 |
| 13 | 60,461,410 |
| 16 | 66,218,429 |
| 20 | 66,292,704 |
| 21 | 0 new → **Fixpoint reached** |

---

## 🛡️ Safety

- **`--live` never writes to the live store.** All processing runs against RocksDB secondary checkpoints created outside `9c-blockchain/`.
- **Offline `--prune` rewrites `states/` in place.** The new store is validated first, then swapped (`states_gc` → `states`) with automatic rollback; the original is removed only after a successful swap. Stop the node and back up before running it.
- **Output paths are guarded.** `--output`, `--output-dir`, `--checkpoint-dir`, and `--export-dir` are rejected if they resolve inside the source directory, including through `..` or symlinks.

Release snapshots are validated by:

1. Opening the pruned store with native Rust RocksDB
2. Restoring it into a clean test node
3. Syncing against the live Odin network

Only then is a snapshot published.

---

## 🧪 Testing

See **[TESTING.md](./TESTING.md)** for the full test strategy.

- **86 passing tests** (82 unit + 5 integration, 1 ignored), zero external dependencies
- Tests cover parsers, Bencodex decoding, epoch filtering, metadata, live-keys
- The chain reader is tested against a synthetic RocksDB fixture (3 blocks)
- No test ever touches `~/9c-blockchain`
- `cargo test` completes in ~2 s

---

## 🚦 Current Status

| Component | Status | Description |
| :--- | :---: | :--- |
| **Direct 3-Scan GC** | ✅ Rust | Direct RocksDB traversal without export files (`--scan-gc`) |
| **CSR Graph BFS** | ✅ Rust | Sub-5s in-memory BFS over 390M+ edges |
| **Live Checkpoints** | ✅ Rust | RocksDB secondary mode with memtable sync |
| **Snapshot Engine** | ✅ Rust | Multi-threaded state & partition generation |
| **Integrity & Verification**| ✅ Rust | BLAKE3 manifests & RocksDB integrity checks |
| **Metadata & Tip Reader** | ✅ Rust | Native Bencodex reader & chain tip discovery |

---

## 🗺️ Roadmap

**Completed:** Live snapshots · 100% Rust snapshot engine · Direct 3-Scan GC Pipeline (`--scan-gc`) · In-Memory CSR Graph BFS · Multi-tier epoch limits & checkpoint filtering · BLAKE3 verification · Multi-threaded compression · RocksDB secondary mode checkpoints · Native Bencodex chain reader · Zero-scratch I/O architecture.

**100% Rust 🦀** — Zero C#/.NET runtime dependencies. Everything runs in a single, high-performance binary.

---

## 🎯 Design Goals

- Keep production nodes online
- Never touch the live database
- Produce deterministic snapshots
- Reduce storage usage
- Improve snapshot generation performance
- Maintain compatibility with Nine Chronicles

---

## 🤝 Acknowledgments

Inspired by the original [NineChronicles.Snapshot](https://github.com/planetarium/NineChronicles.Snapshot) by Planetarium. The State Trie Garbage Collection pipeline in `nc-snapshot` is an original engineering extension designed to improve snapshot performance while preserving compatibility with the official ecosystem.

---

## 📄 License

MIT
