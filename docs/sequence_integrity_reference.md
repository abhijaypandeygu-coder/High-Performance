# M01.04 Sequence Integrity Reference

## Configuration (`config/sequence_integrity.json`)

Loaded via `SequenceConfigLoader::load_from_file(path)` or `SequenceConfigLoader::load_from_json(json)`.

### Top-Level Fields
- `config_version` (string): Configuration schema version (e.g. `"1.0.0"`).
- `enabled` (bool): Global enable/disable switch.
- `default_policy` (object): Default `SequencePolicy` applied to all sources.
- `source_overrides` (map<string, SequencePolicy>): Per-`source_id` policy overrides.

### `SequencePolicy` Fields
- `enabled` (bool, default `true`)
- `numeric_type` (`"Uint32"` | `"Uint64"`, default `"Uint64"`)
- `sequence_field` (string, default `"source_sequence"`)
- `allow_metadata_fallback` (bool, default `true`)
- `required` (bool, default `true`)
- `expected_step` (uint64 > 0, default `1`)
- `allow_synthetic_sequence` (bool, default `false`)
- `allow_wraparound` (bool, default `false`)
- `scope_dimensions` (array of `"Source"`, `"Venue"`, `"Channel"`, `"Instrument"`, `"Session"`, `"Partition"`)
- `burst_gap_threshold` (uint64, default `5`)
- `large_gap_threshold` (uint64, default `100`)
- `catastrophic_gap_threshold` (uint64, default `10000`)
- `duplicate_window_size` (size_t, default `1024`)
- `reorder_window_size` (size_t, default `64`)
- Dispositions (`"Accept"` | `"AcceptAndFlag"` | `"Quarantine"` | `"Exclude"`):
  - `missing_sequence_disposition` (default `"Quarantine"`)
  - `malformed_sequence_disposition` (default `"Quarantine"`)
  - `duplicate_disposition` (default `"Exclude"`)
  - `conflicting_duplicate_disposition` (default `"Quarantine"`)
  - `out_of_order_disposition` (default `"AcceptAndFlag"`)
  - `gap_disposition` (default `"AcceptAndFlag"`)

## Anomaly & Error Codes

| Code | Source | Description |
| :--- | :--- | :--- |
| `SEQ_MISSING` | Coordinator / Parser | Required sequence number is missing or empty |
| `SEQ_MALFORMED` | Coordinator / Parser | Sequence string is non-numeric, negative, fractional, or overflows target integer type |
| `SEQ_SCOPE_RESOLUTION_FAILED` | Coordinator / ScopeResolver | Required scope dimension could not be resolved from record/metadata |
| `SEQ_EXACT_DUPLICATE` | DuplicateDetector | Sequence number already seen in scope window with identical payload fingerprint |
| `SEQ_CONFLICTING_DUPLICATE` | DuplicateDetector | Sequence number already seen in scope window with different payload fingerprint |
| `SEQ_POTENTIAL_DUPLICATE` | DuplicateDetector | Sequence number already seen with missing/empty fingerprint |
| `SEQ_GAP_DETECTED` | SequenceGapDetector | Observed sequence jumped ahead of expected sequence |
| `SEQ_WRAPAROUND` | SequenceGapDetector | Sequence wrapped around Uint32/Uint64 boundary when `allow_wraparound=true` |
| `SEQ_OUT_OF_ORDER` | OutOfOrderDetector | Observed sequence is less than highest accepted sequence (within reorder tolerance) |
| `SEQ_LATE_ARRIVAL` | OutOfOrderDetector | Observed sequence is behind highest accepted sequence beyond `reorder_window_size` |
| `SEQ_REPORT_IO_ERROR` | SequenceIntegrityReporter | Failed to open JSONL output path |
| `SEQ_REPORT_WRITE_ERROR` | SequenceIntegrityReporter | Failed while writing JSONL output |
| `SEQ_PARQUET_DISABLED` | SequenceIntegrityReporter | `export_parquet()` called when built without `-DLOB_ENABLE_PARQUET=ON` |

## Primary Public API

```cpp
using namespace lob::ingestion::sequence_integrity;

auto cfg_res = SequenceConfigLoader::load_from_file("config/sequence_integrity.json");
SequenceIntegrityCoordinator coordinator(cfg_res.value());

// Per-event processing
SequenceIntegrityEventResult res = coordinator.process_record(raw_record, normalized_timestamps);

// Recovery marker ingestion
RecoveryEvaluationResult eval = coordinator.process_recovery_marker(scope, marker, verification_ctx, ts_domains);

// End-of-run finalization
std::size_t unrecovered = coordinator.finalize_run(end_ts_domains);

// Diagnostic export
SequenceIntegrityReporter reporter;
auto lines = reporter.export_jsonl("report.jsonl", coordinator.build_report_bundle());
```

## Limitations & Design Guarantees

1. **No Event Fabrication**: Gap detection records `SequenceGap` and `IncompleteEventInterval` metadata without synthesizing fake market events.
2. **No Event Reordering**: `OutOfOrderDetector` classifies and flags out-of-order/late arrivals without mutating stream order.
3. **Bounded Memory**: `DuplicateDetector` uses FIFO eviction per scope, `IncompleteIntervalTracker` bounds open intervals per scope and globally, `RecoveryMarkerManager` bounds audit history, and `SequenceIntegrityMetrics` uses a fixed-capacity ring buffer for latency percentiles.
4. **Separate Timestamp Domains**: `IntervalTimestampDomains` computes `exchange_duration_ns()`, `receive_duration_ns()`, and `ingestion_duration_ns()` strictly within each domain and returns `std::nullopt` if either boundary is absent or regressed.
5. **Optional Parquet Export**: Parquet export is compiled only when `LOB_HAS_PARQUET=1` (`-DLOB_ENABLE_PARQUET=ON`).
