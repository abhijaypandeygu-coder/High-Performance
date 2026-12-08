# M03.05 | Book Snapshot & Restoration — Architecture

## Overview

M03.05 (`lob::order_book::snapshot`) provides deterministic full-book snapshot capture, logical state versioning, canonical JSON serialization with SHA-256 integrity verification, structural validation, and atomic book restoration on top of M03.01–M03.04.

- **`BookStateVersionManager`**: Monotonic logical state version (`commit_mutation()`, `restore_version()`). Read-only queries and snapshot captures never advance the version.
- **`BookSnapshotBuilder`**: Captures bid levels (descending), ask levels (ascending), and per-level FIFO queues into an immutable `BookSnapshot`.
- **`SnapshotSerializer` / `SnapshotLoader`**: Canonical JSON (`schema_version = 1`, `book_impl_version = 1`), SHA-256 checksum over the canonical body, atomic temp-file + rename persistence, and strict schema/checksum verification on load.
- **`SnapshotValidator`**: Verifies schema/book versions, side/price ordering, unique price levels & order IDs, checked aggregate sums, and order counts.
- **`BookRestorer`**: Validates candidate snapshot, builds a fresh temporary `(BidSide, AskSide, OrderQueueManager)` off-line, and atomically swaps state (`noexcept` `swap()`) only after all checks succeed.
