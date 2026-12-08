# M02.04 Checkpointing Architecture

## Overview

The Checkpointing subsystem (`lob::replay::checkpointing`) provides deterministic, crash-safe, and verifiable state persistence and recovery for the replay engine. It integrates with:
- **M02.01 Replay Clock**: captures and restores `simulation_timestamp_ns`, `ReplayMode`, `ReplaySpeed`, and `ReplayClockState` without persisting `std::chrono::steady_clock` anchors.
- **M02.02 Event Ordering**: records `ordering_policy_id` and `ordering_config_fingerprint` in `CheckpointMetadata` for strict compatibility checks.
- **M02.03 Replay Window Controls**: records `window_config_fingerprint` and `ReplayPositionSnapshot` (`last_processed_ordinal`, `next_selected_cursor`, `selected_stream_position`, `processed_event_count`).

## Atomic Checkpoint Write Flow

Checkpoints are written to `checkpoints/run_<id>/checkpoint_<seq>/` using a write-to-temp, flush, checksum, and atomic rename protocol so that partial or crashed writes never appear as valid checkpoints.

```mermaid
flowchart TD
    A["CheckpointManager::create_checkpoint"] --> B["Capture Book, Clock, Position"]
    B --> C["BinaryCheckpointSerializer::serialize_state"]
    C --> D["CheckpointIntegrity::compute_sha256_hex"]
    D --> E["Write state.bin, manifest.json, integrity.json to .tmp dir"]
    E --> F["Flush & Verify File Sizes / Checksums"]
    F --> G["Atomic Rename .tmp -> checkpoint_<seq>"]
    G --> H["Update checkpoint_index.json & Enforce Retention"]
```

## Prepare-Then-Commit Restoration Flow

Restoration validates all files, SHA-256 digests, and compatibility contexts before mutating any live state. If any commit step fails, `CheckpointRestorer` rolls back to the pre-restore snapshots.

```mermaid
flowchart TD
    A["CheckpointManager::restore_checkpoint"] --> B["CheckpointStorage::load_checkpoint_files"]
    B --> C["CheckpointValidator::validate_checkpoint"]
    C -->|Invalid / Incompatible| D["Abort (Live State Untouched)"]
    C -->|Valid| E["BinaryCheckpointSerializer::deserialize_state"]
    E --> F["Capture Backup Snapshots (Book, Clock, Position)"]
    F --> G["Commit Book -> Clock -> Position"]
    G -->|Commit Error| H["Rollback to Backup Snapshots"]
    G -->|Success| I["Return RestoreResult"]
```

## M02.01–M02.04 Integration

```mermaid
flowchart LR
    M0201["M02.01 Replay Clock"] -->|IReplayStateProvider| M0204["M02.04 CheckpointManager"]
    M0202["M02.02 Event Ordering"] -->|ordering_config_fingerprint| M0204
    M0203["M02.03 Replay Window"] -->|IReplayPositionProvider & window_fp| M0204
    M03["M03 Limit Order Book (or InMemoryBookAdapter)"] -->|IBookSnapshotProvider| M0204
```
