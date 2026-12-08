# M02.03 Replay Window Controls — Architecture

## Overview

The Replay Window Controls module (`lob::replay::window`) sits between **M02.01 Deterministic Event Ordering** (`OrderingEngine`) and **M02.02 Replay Clock & Simulation Time** (`ReplayClock`). It selects a deterministic, reproducible subset of ordered market events based on time boundaries, custom windows, instrument/event-type filters, and bounded event caps, while preserving M02.01 ordering and producing an M02.02-compatible `OrderingResult`.

## Pipeline Architecture

```mermaid
flowchart LR
    Ord["M02.01 OrderingEngine\n(OrderingResult)"] --> Val["ReplayWindowValidator"]
    Val --> TS["TimestampRangeFilter\n(Exchange / Receive / Ingestion)"]
    TS --> CW["CustomWindowSelector\n(Multi-Window & Deduplication)"]
    CW --> Inst["InstrumentFilter\n(All / Include / Exclude)"]
    Inst --> Type["EventTypeFilter\n(CanonicalEventType)"]
    Type --> Bound["BoundedEventSelector\n(start_ordinal & caps)"]
    Bound --> Res["ReplayWindowResult\n(filtered_ordering_result)"]
    Res --> Clk["M02.02 ReplayClock\n(Simulation Execution)"]
```

## Component Responsibilities

- **`ReplayWindowConfigLoader` & `ReplayWindowValidator`**: Parses JSON configurations (supporting both ISO-8601 and epoch nanoseconds), computes deterministic SHA-256 configuration fingerprints, and validates bounds, include lists, custom windows, and interval durations.
- **`TimestampRangeFilter`**: Evaluates global `replay_start_ns` and `replay_end_ns` against the configured `TimestampField` (`Exchange`, `Receive`, or `Ingestion`) with inclusive/exclusive boundary semantics and explicit `MissingTimestampPolicy` handling (without fabricating timestamps).
- **`CustomWindowSelector`**: Evaluates one or more `TimeWindow` intervals, deduplicating events that match multiple overlapping windows and recording per-window event counts.
- **`InstrumentFilter` & `EventTypeFilter`**: Apply `All`, `Include`, or `Exclude` filtering over canonical `instrument_id` and `CanonicalEventType`, respecting `UnknownIdentifierPolicy`.
- **`BoundedEventSelector`**: Applies deterministic `start_ordinal` (matching M02.01 `output_ordinal`), global `max_events`, `max_events_per_instrument`, and `max_events_per_window` caps.
- **`ReplayIntervalManager`**: Resolves `ReplayInterval` metadata for `ExplicitRange`, `FixedDuration`, `CustomWindows`, and `DatasetRange` (using M01.06 `DatasetManifest::coverage` with event-bounds fallback).
- **`ReplayWindowController`**: Orchestrates the full pipeline and emits `ReplayWindowResult` with `filtered_ordering_result`, `selected_metadata`, `diagnostics`, and `summary`.
