# M01.03 Timestamp Provenance & Preservation

Each `NormalizedTimestampSet` preserves:
- `original_exchange` and `original_receive` (`OriginalTimestamp`):
  - `raw_value`, `numeric_value`
  - `provenance`: `source_id`, `source_field`, `original_unit`, `original_format`, `original_timezone`, `source_precision`, `semantics` (`ReceiveTimeSemantics`), `extraction_status`, `unit_inferred`
- `history` (`TimestampTransformationHistory`):
  - Ordered `TimestampTransformationStage` entries (`Original` -> `Normalized`) with `config_version` and `run_id`.
- `ingestion_capture_component` and `ingestion_monotonic_ns`.
