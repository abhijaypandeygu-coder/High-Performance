# M02.03 Replay Window Controls — Reference

## Boundary Semantics

- **Global Range (`replay_start_ns`, `replay_end_ns`)**:
  - `inclusive_start = true` (default): `ts >= replay_start_ns`; `false`: `ts > replay_start_ns`.
  - `inclusive_end = true` (default): `ts <= replay_end_ns`; `false`: `ts < replay_end_ns`.
  - Unbounded on either side when `std::nullopt`.
- **Custom Windows (`TimeWindow`)**:
  - Each window carries its own `inclusive_start` and `inclusive_end` flags.
  - Events matching multiple overlapping windows are **deduplicated** and assigned to the first matching window index.

## Filter Precedence

`ReplayWindowController` evaluates filters in a fixed, deterministic order:
1. Configuration validation (`ReplayWindowValidator`)
2. `TimestampRangeFilter` (global start/end & missing-timestamp policy)
3. `CustomWindowSelector` (when `IntervalMode::CustomWindows` or `custom_windows` is non-empty)
4. `InstrumentFilter` (`All` / `Include` / `Exclude`; empty `Include` list is rejected by validation)
5. `EventTypeFilter` (`All` / `Include` / `Exclude` over `CanonicalEventType`)
6. `BoundedEventSelector` (`start_ordinal`, `max_events`, `max_events_per_instrument`, `max_events_per_window`)

## Diagnostics

`ReplayWindowDiagnosticsCollector` records structured `ReplayWindowDiagnostic` entries across 18 `ReplayWindowDiagnosticCode` values:
- Configuration & validation: `INVALID_REPLAY_START`, `INVALID_REPLAY_END`, `START_AFTER_END`, `EMPTY_INCLUDE_LIST`, `OVERLAPPING_CUSTOM_WINDOWS`, `DUPLICATE_CUSTOM_WINDOW`, `INVALID_INTERVAL_DURATION`, `INVALID_CANONICAL_EVENT_TYPE`, `CONFIGURATION_LOAD_FAILED`
- Runtime & selection: `UNKNOWN_INSTRUMENT_ID`, `UNKNOWN_SOURCE_ID`, `MISSING_TIMESTAMP`, `UNORDERED_INPUT_DETECTED`, `OUT_OF_WINDOW_EVENT`, `EMPTY_REPLAY_WINDOW`, `ZERO_SELECTED_EVENTS`, `INTERVAL_BOUNDARY_AMBIGUITY`, `DATASET_RANGE_UNAVAILABLE`

## Limitations

- `DatasetRange` relies on `DatasetManifest::coverage` when provided, falling back to the min/max timestamps of the input event slice when no manifest is attached.
- Timestamps are never fabricated for events with missing or invalid timestamps; behavior is governed strictly by `MissingTimestampPolicy`.
