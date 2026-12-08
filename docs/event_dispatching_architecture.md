# Event Dispatching Architecture (M02.05)

## Overview

The Event Dispatching module (`lob_replay_dispatch`, namespace `lob::replay::dispatch`) is the final stage of the M02 Deterministic Replay Engine. It sits downstream of **M02.01 (`OrderingEngine`)**, **M02.03 (`ReplayWindowController`)**, and **M02.02 (`ReplayClock`)**, and delivers ordered, paced `NormalizedMarketEvent` instances to registered downstream consumers (order book adapters, trade audit logs, metrics collectors, strategy engines) with deterministic routing, synchronous execution, back-pressure control, configurable error policies, and disk-backed invalid-event quarantine.

## Pipeline Architecture

```mermaid
flowchart LR
    M0201["M02.01 OrderingEngine"] --> M0203["M02.03 ReplayWindowController"]
    M0203 --> M0202["M02.02 ReplayClock"]
    M0202 --> DISP["M02.05 EventDispatcher"]

    subgraph DispatchPipeline["EventDispatcher Pipeline"]
        VAL["InvalidEventValidator"]
        BP["BackPressureController"]
        RTR["EventRouter + EventHandlerRegistry"]
        EXEC["EventExecutionEngine (Synchronous)"]
        ERR["HandlerErrorManager + ErrorPolicyManager"]
        QUAR["InvalidEventQuarantine (JSONL + Manifest + Index)"]
        MET["EventProcessingMetrics"]
    end

    DISP --> VAL
    VAL -->|Invalid| QUAR
    VAL -->|Valid| BP
    BP -->|Normal / HighWatermark| RTR
    RTR --> EXEC
    EXEC --> ERR
    ERR -->|QuarantineAndContinue| QUAR
    EXEC --> MET
```

## Core Components

| Component | Responsibility |
| :--- | :--- |
| `EventHandlerRegistry` | Stores `HandlerRegistration` entries indexed by `CanonicalEventType`, enforcing unique handler IDs (configurable) and deterministic priority ordering `(priority ASC, handler_id ASC)`. |
| `EventRouter` | Resolves the ordered list of enabled `IEventHandler` pointers for a given `CanonicalEventType` without mutating handler state. |
| `InvalidEventValidator` | Validates incoming `NormalizedMarketEvent` invariants (non-empty `instrument_id`, known `CanonicalEventType`, payload variant alignment, non-negative quantities/prices) prior to handler invocation. |
| `BackPressureController` | Hysteresis-based watermark state machine (`Normal` -> `HighWatermark` -> `Blocked` -> `Recovered`) driven by queue depth and handler `is_back_pressured()` signals. |
| `EventExecutionEngine` | Executes matched handlers synchronously in deterministic priority order, measuring per-handler latency and aggregating `HandlerResult` outcomes. |
| `ErrorPolicyManager` & `HandlerErrorManager` | Applies `ErrorPolicy` (`FailFast`, `QuarantineAndContinue`, `SkipAndLog`) on handler failures and records structured error diagnostics. |
| `InvalidEventQuarantine` | Persists invalid or quarantined events to `<quarantine_dir>/run_<run_id>/invalid_events.jsonl` alongside `manifest.json` and `quarantine_index.json`. |
| `EventProcessingMetrics` | Tracks received, dispatched, succeeded, failed, quarantined, unhandled, and back-pressure counters plus per-event-type, per-handler, and latency statistics. |
| `EventDispatcher` | Top-level facade implementing `IEventDispatcher`, coordinating validation, back-pressure, routing, execution, error handling, quarantine, and metrics. |

## Determinism & Checkpoint-Resume Guarantees

1. **Deterministic Handler Ordering**: Handlers are always invoked in strict `(priority ASC, handler_id ASC)` order. Identical replay inputs produce identical handler invocation traces and `DispatchMetricsSnapshot` counters.
2. **Synchronous Execution**: `HandlerExecutionMode::Synchronous` ensures each event completes all downstream handlers before the next event is dispatched, eliminating race conditions.
3. **M02.04 Checkpoint-Resume Compatibility**: Because `EventDispatcher` is stateless with respect to order book state, a replay can be checkpointed at event $N$ via `CheckpointManager`, restored into a fresh `InMemoryBookAdapter` and fresh `EventDispatcher`, and resumed from event $N+1$ to produce a bit-for-bit identical `BookSnapshot`.

## Performance Benchmarks

Measured with `lob_dispatch_benchmarks --benchmark_min_time=0.5s` on a 16-core x86_64 CPU (GCC 16.1.0, `-O3 -DNDEBUG`):

| Benchmark | CPU Time | Throughput |
| :--- | ---: | ---: |
| `BM_Dispatch_SingleHandler_100k` | 66.8 ms | **1.50 M events/s** |
| `BM_Dispatch_MultiHandler_100k` (3 handlers) | 134.4 ms | **744.2 k events/s** |
| `BM_Dispatch_SingleHandler_1M` | 609.4 ms | **1.64 M events/s** |
| `BM_Dispatch_WithValidationAndMetrics_100k` | 69.4 ms | **1.44 M events/s** |
| `BM_Dispatch_BackPressureCheck_100k` | 0.234 ms | **426.7 M checks/s** |
