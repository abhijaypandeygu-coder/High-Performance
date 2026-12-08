# Replay Diagnostics Architecture (M02.06)

## Overview
The Replay Diagnostics module (`lob_replay_diagnostics`) provides **non-intrusive, deterministic observability** across the entire replay pipeline (`M02.01 -> M02.03 -> M02.02 -> M02.05 -> M02.04`). It observes event lifecycle transitions, timing/speed/lag metrics, handler exceptions, skipped/excluded events, and checkpoint metadata without mutating replay state or altering execution determinism.

## Component Architecture

```
+-------------------------------------------------------------------+
|                     ReplayDiagnosticsManager                      |
|  (Implements IReplayDiagnostics; coordinates all trackers/stores) |
+-------------------------------------------------------------------+
   |            |              |                |             |
   v            v              v                v             v
EventAccounting SkippedEvent   HandlerException Timing/Speed  DiagnosticStorage
                Tracker        Tracker          & Lag Calc    & Serialization
```

### Key Components
1. **EventAccounting** (`event_accounting.hpp/.cpp`):
   - Tracks per-stage event counts (`received`, `selected`, `admitted`, `dispatched`, `processed`, `failed`, `skipped`, `quarantined`) with per-instrument and per-source breakdowns.
2. **SkippedEventTracker** (`skipped_event_tracker.hpp/.cpp`):
   - Records bounded samples and reason counts (`OutOfWindow`, `ExcludedInstrument`, `FilteredBySource`, `Duplicate`, `InvalidState`) for events excluded before dispatch.
3. **HandlerExceptionTracker** (`handler_exception_tracker.hpp/.cpp`):
   - Captures bounded exception records (`event_id`, `handler_name`, `exception_type`, `message`, `sim_timestamp_ns`) and per-handler/per-type counts.
4. **Timing, Speed & Lag** (`replay_timing_diagnostics.hpp/.cpp`, `replay_speed_calculator.hpp/.cpp`, `replay_lag_calculator.hpp/.cpp`):
   - Measures simulation vs. wall-clock elapsed time, effective replay speed ratio, handler execution duration, and simulation-to-wall lag percentiles/averages.
5. **Configuration & Fingerprinting** (`diagnostic_config.hpp/.cpp`, `configuration_fingerprint.hpp/.cpp`, `replay_configuration_store.hpp/.cpp`):
   - Computes deterministic SHA-256 fingerprints of `ReplayConfigurationSnapshot` for reproducibility verification.
6. **Summary, Serialization & Storage** (`replay_execution_summary.hpp/.cpp`, `diagnostic_serializer.hpp/.cpp`, `diagnostic_storage.hpp/.cpp`):
   - Produces structured `ReplayExecutionSummary` reports and persists JSON diagnostic artifacts.

## Determinism Guarantees
- **Read-Only Observation**: `ReplayDiagnosticsManager` never feeds back into ordering, windowing, clock advancement, or dispatch decisions.
- **FakeWallClockProvider Support**: Using `FakeWallClockProvider` in tests/simulations yields identical accounting, timing, configuration fingerprints, and execution summaries across repeated runs.
