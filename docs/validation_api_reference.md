# M01.02 API & Interface Reference

- **`SchemaValidationEngine`** (`src/ingestion/validation/engine/schema_validation_engine.hpp`):
  - `validate(record, context, record_index)` -> `ValidationReport`
  - `validate_batch(span<const RawMarketRecord>, context, starting_index)` -> `BatchValidationReport`
- **`SchemaRegistry`** (`src/ingestion/validation/schema/schema_registry.hpp`):
  - `load_event_schemas_from_file(path)` / `load_instrument_rules_from_file(path)`
  - `register_event_alias(source_id, alias, canonical)` / `register_side_alias(source_id, alias, side)`
- **`QuarantineManager`** (`src/ingestion/validation/quarantine/quarantine_manager.hpp`):
  - `quarantine(raw_record, validation_report, run_id)` -> `Result<QuarantineRecord>`
  - `query(filter)` -> `Result<std::vector<QuarantineRecord>>`
  - `reprocess(filter, engine, context, on_valid)` -> `Result<ReprocessSummary>`
- **`ValidationMetrics`** (`src/ingestion/validation/metrics/validation_metrics.hpp`):
  - `record_validation(report, latency_us)` / `record_batch(batch, duration_ms)`
  - `pass_rate()`, `failure_rate()`, `average_latency_us()`, `percentile_latency_us(p)`, `throughput_records_per_sec()`
