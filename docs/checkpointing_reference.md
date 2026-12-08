# M02.04 Checkpointing Reference

## Binary Format (`state.bin`)

`BinaryCheckpointSerializer` encodes `CheckpointState` in little-endian binary format:
- **Magic Header**: `LOBCKPT1` (8 bytes)
- **Format Version**: `uint32_t` (currently `1`)
- **Bounds-Checked Collections**: every vector/string length is validated against maximum bounds before allocation to prevent OOM on corrupt payloads.
- **BookSnapshot**: `instruments` -> `instrument_id`, `book_version`, `bids` (`PriceLevelSnapshot`), `asks` (`PriceLevelSnapshot`). All prices (`price_ticks`) and quantities (`remaining_qty`) are stored as exact `int64_t` integers.
- **ReplayClockSnapshot**: `simulation_timestamp_ns` (`int64_t`), `mode`, `speed`, `state`. No `steady_clock` timestamps are serialized.
- **ReplayPositionSnapshot**: `last_processed_ordinal`, `next_selected_cursor`, `selected_stream_position`, `processed_event_count`, `dataset_id`, `window_fingerprint`.

## Sidecar Files

- `manifest.json`: human-readable `CheckpointMetadata` (IDs, timestamps, fingerprints, counts, SHA-256 digests).
- `integrity.json`: `payload_sha256`, `metadata_sha256`, and `payload_size_bytes`.
- `checkpoint_index.json`: per-run index of published checkpoints.

## Configuration (`config/replay/checkpoint_config.json`)

| Field | Type | Description |
| :--- | :--- | :--- |
| `enabled` | `bool` | Enables/disables checkpointing |
| `output_directory` | `string` | Root directory for `run_<id>` folders |
| `interval_mode` | `string` | `EventCount`, `SimulationTime`, or `Manual` |
| `event_interval` | `uint64` | Events between checkpoints (must be `> 0` in `EventCount` mode) |
| `simulation_time_interval_ns` | `int64` | Simulation ns between checkpoints (must be `> 0` in `SimulationTime` mode) |
| `max_retained_checkpoints` | `uint32` | Maximum checkpoints kept per run |
| `strict_compatibility_check` | `bool` | Reject mismatched dataset/ordering/window fingerprints |
| `failure_policy` | `string` | `ContinueAndLog`, `PauseAndReport`, or `StopReplay` |

## Failure Policies

- `ContinueAndLog`: logs the error in `CheckpointManager::failure_log()` and allows replay to continue.
- `PauseAndReport`: logs the error and sets `should_pause_replay() == true`.
- `StopReplay`: logs the error and sets `should_stop_replay() == true`.

## M03 Limit Order Book Adapter Note

M02.04 defines `IBookSnapshotProvider` (`capture_book_snapshot()`, `restore_book_snapshot()`) and ships `InMemoryBookAdapter` for standalone testing. When M03 (Limit Order Book) is integrated, implement `IBookSnapshotProvider` on the M03 book engine to map live price levels and FIFO order queues to/from `BookSnapshot`.
