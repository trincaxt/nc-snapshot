# Security Policy

## Supported versions

| Version | Supported |
| :--- | :---: |
| 2.1.x | ✅ |
| < 2.1 | ❌ |

## Operational safety — read before pruning

`nc-snapshot` reads a Nine Chronicles blockchain store and writes archives
outside it. The GC stage (`--prune`) deletes every state-trie node that is not
reachable from the tip state root. A wrong invocation can destroy state that
cannot be regenerated without a full resync.

Golden rules:

1. **Stop `NineChronicles.Headless` before an offline prune.** If the node must
   stay online, use `--live`: the tool then works on a RocksDB secondary
   checkpoint and never writes to the live store.
2. **Back up `states/`** (or the whole `9c-blockchain/` directory) to a
   different disk before the first prune. Offline pruning swaps `states/`
   in place (`states_gc` → `states`, with rollback on failure), so a backup is
   the only recovery path if the result is wrong.
3. **Keep outputs outside the blockchain directory.** `--output`,
   `--output-dir`, `--checkpoint-dir`, and `--export-dir` are rejected when
   they resolve inside `-s`, including through `..` or symlinks.
4. **Verify before restoring.** Run `nc-snapshot verify <archive>` and keep the
   `.blake3` manifest next to the archive.
5. **Run one prune at a time.** Never point two writers at the same store.

## Reporting a vulnerability

Do **not** open a public issue for security problems.

Use GitHub's private vulnerability reporting:
<https://github.com/trincaxt/nc-snapshot/security/advisories/new>

Include the version (`nc-snapshot --version`), the exact command line, and a
minimal reproduction. You can expect an acknowledgement within 72 hours and a
fix or mitigation plan within 14 days for confirmed issues.

## Scope

In scope:

- path traversal, or writes outside the declared output paths
- archive extraction issues
- unsafe parsing of Bencodex/trie data (panics, out-of-bounds reads, unbounded
  allocation)
- checksum or manifest bypass
- privilege issues in the published release binaries

Out of scope:

- denial of service caused by a deliberately corrupt local database
- issues that require an already-compromised host
- bugs in the Nine Chronicles node itself (report those to Planetarium)
