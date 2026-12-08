# M01.04 Sequence Integrity Architecture

## Overview

The Sequence Integrity subsystem (`lob::ingestion::sequence_integrity`) validates sequence continuity, detects duplicates, gaps, and out-of-order arrivals, manages evidence-based recovery lifecycles, and tracks incomplete event intervals across independent sequence scopes. It operates downstream of M01.01 (Sources), M01.02 (Schema Validation), and M01.03 (Timestamp Normalization), preserving raw observations without fabricating missing events or reordering market data.

## End-to-End Pipeline Flow

```mermaid
flowchart LR
    A["RawMarketRecord + NormalizedTimestampSet"] --> B["SequenceParser"]
    B --> C["SequenceScopeResolver"]
    C --> D["EventFingerprintGenerator"]
    D --> E["DuplicateDetector"]
    E -->|"Non-duplicate"| F["SequenceGapDetector"]
    F --> G["OutOfOrderDetector"]
    E -->|"Duplicate"| H["ContinuityValidator"]
    G --> H
    F -->|"Gap detected"| I["RecoveryMarkerManager"]
    F -->|"Gap detected"| J["IncompleteIntervalTracker"]
    I -->|"Verified recovery"| J
    I --> H
    H --> K["SequenceIntegrityMetrics"]
    K --> L["SequenceIntegrityReporter (JSONL / Parquet)"]
```

## Continuity State Machine

Each resolved `SequenceScopeKey` maintains an independent deterministic state machine in `ContinuityValidator`:

```mermaid
stateDiagram-v2
    [*] --> Uninitialized
    Uninitialized --> Continuous : First valid sequence
    Uninitialized --> Invalid : Missing/Malformed sequence
    Continuous --> Continuous : In-order event
    Continuous --> GapDetected : Sequence jump detected
    Continuous --> OutOfOrder : Out-of-order / late arrival
    Continuous --> DuplicateDetected : Duplicate event
    Continuous --> Invalid : Parse failure
    GapDetected --> Recovering : Recovery start marker
    GapDetected --> Resynchronized : Verified recovery / reset
    OutOfOrder --> Continuous : In-order event resumes
    OutOfOrder --> GapDetected : Gap detected
    DuplicateDetected --> Continuous : In-order event resumes
    Recovering --> Resynchronized : Verified completion marker
    Recovering --> GapDetected : Recovery failed / timed out
    Resynchronized --> Continuous : Subsequent in-order event
    Invalid --> Continuous : Valid in-order event
```

## Gap & Recovery Lifecycle

`SequenceGapDetector` classifies missing sequence ranges without inventing synthetic events. `RecoveryMarkerManager` tracks all 13 `RecoveryMarkerType`s and enforces evidence-based verification (`require_verified_recovery`):

```mermaid
flowchart TD
    G1["SequenceGap Detected (Open)"] --> R1["Recovery Start Marker (SnapshotStart / ReplayStart / GapFillStart)"]
    R1 --> R2{"Evidence Verified?"}
    R2 -->|"MissingSequencesReconciled / SnapshotBoundaryVerified / TrustedProviderSignal"| R3["Gap Status: Recovered"]
    R2 -->|"Partial overlap"| R4["Gap Status: PartiallyRecovered"]
    R2 -->|"Unverified & require_verified_recovery=true"| R5["Remains Open / Unverified Audit Entry"]
    R1 -->|"Failed / Aborted / TimedOut"| R6["RecoveryStatus: Failed/Aborted/TimedOut"]
    G1 -->|"End of Run"| R7["Gap Status: ClosedWithoutRecovery"]
```

## Incomplete Event Interval Lifecycle

`IncompleteIntervalTracker` maps open gaps to bounded `TrackedIncompleteInterval` records with strictly separated timestamp domains (`exchange`, `receive`, `ingestion`) — never mixing domains or fabricating missing boundaries:

```mermaid
stateDiagram-v2
    [*] --> Open : open_from_gap / open_interval
    Open --> Open : Adjacent/overlapping gap merged
    Open --> PartiallyRecovered : record_partial_recovery
    PartiallyRecovered --> PartiallyRecovered : Additional partial progress
    Open --> Recovered : close_as_recovered / close_by_gap_id
    PartiallyRecovered --> Recovered : close_as_recovered / close_by_gap_id
    Open --> Unresolved : Bounded-capacity eviction / close_as_unresolved
    PartiallyRecovered --> Unresolved : Bounded-capacity eviction / close_as_unresolved
    Open --> ClosedWithoutRecovery : finalize_run (close_all_open_without_recovery)
    PartiallyRecovered --> ClosedWithoutRecovery : finalize_run (close_all_open_without_recovery)
```

## Component Responsibilities

| Component | File(s) | Responsibility |
| :--- | :--- | :--- |
| Core Types & Scope | `sequence_types.hpp`, `sequence_scope.hpp` | Strongly-typed enums, structs, `SequenceScopeKey` with canonical ID & hash |
| Config Loader | `sequence_config.hpp/.cpp` | JSON config parsing, strict validation, per-source policy overrides |
| Parser & Scope Resolver | `sequence_parser.hpp/.cpp`, `sequence_scope_resolver.hpp/.cpp` | Uint32/Uint64/string parsing, missing vs malformed classification, scope key resolution |
| Fingerprinting | `event_fingerprint.hpp/.cpp` | Deterministic 64-bit FNV-1a + SplitMix64 payload fingerprinting |
| Duplicate Detector | `duplicate_detector.hpp/.cpp` | Bounded FIFO window per scope; Exact vs Conflicting vs Potential duplicates |
| Gap Detector | `sequence_gap_detector.hpp/.cpp` | Expected-step tracking, wraparound, session reset, gap classification & severity |
| Out-of-Order Detector | `out_of_order_detector.hpp/.cpp` | Highest-accepted sequence tracking, bounded reorder tolerance, timestamp regression diagnostics |
| Continuity Validator | `continuity_validator.hpp/.cpp` | Per-scope deterministic continuity state machine & summary |
| Recovery Manager | `recovery_marker_manager.hpp/.cpp` | 13 recovery marker types, evidence-based verification, bounded audit history |
| Interval Tracker | `incomplete_interval_tracker.hpp/.cpp` | Open/merge/close incomplete intervals, separate timestamp-domain durations |
| Metrics & Reporter | `sequence_integrity_metrics.hpp/.cpp`, `sequence_integrity_reporter.hpp/.cpp` | Counters, bounded-memory latency ring buffer, JSONL & optional Parquet export |
| Coordinator | `sequence_integrity_coordinator.hpp/.cpp` | End-to-end orchestration of all M01.04 components |
