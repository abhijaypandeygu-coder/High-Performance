# Deterministic Event Ordering Reference (M02.01)

## Ordering Modes (`OrderingMode`)

| Mode | Primary Key | Secondary / Tie-Breaking | Use Case |
| :--- | :--- | :--- | :--- |
| `SequenceFirst` | Source `sequence_number` within `SequenceScopeMode` | `EventTieBreaker` hierarchy | Single-venue or per-scope sequence-authoritative replay |
| `TimestampFirst` | Configured `TimestampField` (`Exchange`, `Receive`, `Ingestion`) in UTC ns | `EventTieBreaker` hierarchy | Multi-venue chronological merge |
| `Composite` | Configurable combination of timestamp, sequence, source priority, and stable identifiers | `EventTieBreaker` hierarchy | Hybrid multi-feed replay |

## Configuration (`OrderingConfiguration`)

Sample configuration: [`config/replay/ordering_config.json`](../config/replay/ordering_config.json)

Key fields:
- `mode`: `"SequenceFirst" | "TimestampFirst" | "Composite"`
- `primary_timestamp_field`: `"Exchange" | "Receive" | "Ingestion"`
- `fallback_timestamp_fields`: ordered list of fallback `TimestampField` values
- `sequence_scope_mode`: `"PerSource" | "PerSourceInstrument" | "PerSourceSession" | "PerInstrumentSession" | "UpstreamScopeId"`
- `missing_timestamp_policy` / `missing_sequence_policy`: `"Reject" | "Unresolved" | "Fallback" | "WarnAndContinue" | "FailFast"`
- `unknown_source_policy`: `"Reject" | "Unresolved" | "AssignDefaultPriority" | "FailFast"`
- `source_priorities`: map of `source_id -> int32_t` (lower value = higher priority)
- `tie_breakers`: ordered list of `TieBreakerType` (`SourcePriority`, `SourceId`, `SourceSequence`, `SessionId`, `InstrumentId`, `SourceRecordId`, `StableInputOrdinal`)

## Diagnostics (`OrderingDiagnosticCode`)

- `TIMESTAMP_REGRESSION`: Primary timestamp decreases across ordered events.
- `SEQUENCE_REGRESSION`: Sequence number decreases within a sequence scope.
- `DUPLICATE_SEQUENCE`: Duplicate sequence number within the same scope.
- `DUPLICATE_ORDERING_KEY`: Identical primary ordering keys detected.
- `MISSING_PRIMARY_TIMESTAMP`: Primary timestamp missing on an input event.
- `MISSING_SEQUENCE_NUMBER`: Sequence number missing on an input event.
- `UNKNOWN_SOURCE`: Event `source_id` not present in `source_priorities`.
- `UNRESOLVED_TIE`: Events remain tied after all configured tie-breakers.
- `INVALID_SOURCE_PRIORITY`: Invalid priority configuration.
- `CROSS_SOURCE_SEQUENCE_CONFLICT`: Conflicting sequence numbers across sources.

## Limitations

- In-memory batch ordering: `OrderingEngine::order()` operates on a `std::vector<NormalizedMarketEvent>` in memory; streaming/windowed out-of-order buffering is outside M02.01 scope.
- `std::stable_sort` is single-threaded (`O(N log N)`).
