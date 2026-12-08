# M01.01 API & Interface Reference

## Core Interface: `IMarketDataSource`
Defined in `src/ingestion/sources/interfaces/imarket_data_source.hpp`:
- `SourceType type() const noexcept`
- `const std::string& source_id() const noexcept`
- `Result<void> initialize(const SourceConfig& config)`
- `Result<ReadBatchResult> read_batch(std::size_t batch_size)`
- `bool has_more() const noexcept`
- `SourceStatus status() const`
- `SourceMetrics metrics() const`
- `void request_stop() noexcept`
- `Result<void> close()`

## Standardized Record: `RawMarketRecord`
Defined in `src/ingestion/sources/common/raw_market_record.hpp`:
- `source_id`, `source_instrument_id`, `internal_instrument_id`
- `raw_event_type`, `raw_side`, `raw_price`, `raw_quantity`, `raw_order_id`
- `source_timestamp`, `source_timestamp_precision`, `receive_timestamp`
- `source_sequence`, `source_metadata`

## Instrument Mapping: `InstrumentMapper`
Defined in `src/ingestion/sources/mapping/instrument_mapper.hpp`:
- `load_from_file(path)` / `load_from_json(json)` / `reload_from_file(path)`
- `resolve(source_id, provider_id, source_symbol)` -> `Result<MappingResolution>`

## Multi-Source Orchestration: `SourceRegistry`
Defined in `src/ingestion/sources/registry/source_registry.hpp`:
- `register_factory(type, factory)`
- `register_source(source, config)` / `register_from_config(multi_config)`
- `initialize_all()`, `run_sequential(consumer)`, `close_all()`
- `status(source_id)`, `metrics(source_id)`, `all_metrics()`, `session_errors()`
