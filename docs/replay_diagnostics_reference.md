# Replay Diagnostics Reference (M02.06)

## Library & Targets
- **CMake Library**: `lob_replay_diagnostics` (links `PUBLIC lob_replay_dispatch`)
- **Unit Tests**: `lob_diagnostics_unit_tests`
- **Integration Tests**: `lob_diagnostics_integration_tests`
- **Benchmarks**: `lob_diagnostics_benchmarks`

## Core Types (`diagnostic_types.hpp`)
- `ReplayRunStatus`: `Initialized`, `Running`, `Paused`, `Completed`, `Failed`, `Aborted`
- `SkipReason`: `OutOfWindow`, `ExcludedInstrument`, `FilteredBySource`, `Duplicate`, `InvalidState`, `Other`
- `EventDiagnosticContext`: `{ event_id, instrument_id, source_id, sim_timestamp_ns, sequence_number }`
- `SkippedEventRecord`: `{ event_id, instrument_id, sim_timestamp_ns, reason, detail }`
- `HandlerExceptionRecord`: `{ event_id, handler_name, exception_type, message, sim_timestamp_ns }`
- `ReplayDiagnosticsSnapshot`: Aggregated snapshot of accounting, timing, lag, checkpoints, back-pressure, and exception/skip counts.

## `ReplayDiagnosticsManager` API (`replay_diagnostics_manager.hpp`)
### Lifecycle
- `start()`, `pause()`, `resume()`, `stop()`, `finalize(ReplayRunStatus)`

### Event Observation (`IReplayDiagnostics`)
- `on_event_received(ctx)`
- `on_event_selected(ctx)`
- `on_event_admitted(ctx)`
- `on_event_dispatched(ctx)`
- `on_event_processed(ctx, handler_duration_ns)`
- `on_event_failed(ctx)`
- `on_event_skipped(record)`
- `on_event_quarantined(ctx, policy_name)`
- `on_handler_exception(record)`

### Checkpoint & Back-Pressure Observation
- `record_checkpoint_created(checkpoint_id, sim_ts_ns, ordinal, duration_ns)`
- `record_resumed_from_checkpoint(checkpoint_id, sim_ts_ns)`
- `record_back_pressure(queue_depth, duration_ns, caused_pause)`

### Reporting
- `snapshot()` -> `ReplayDiagnosticsSnapshot`
- `generate_summary(is_partial)` -> `ReplayExecutionSummary`
- `publish_diagnostics()` -> `Result<void>`
