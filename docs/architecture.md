# M01.01 Source Adapters — Architecture

## Overview

`M01.01` is the entry-point subsystem of the Market Data Ingestion Pipeline (`M01`). Its sole responsibility is to retrieve, parse, identify, and deliver heterogeneous market data as standardized `RawMarketRecord` batches to downstream stages (`M01.02`–`M01.06`).

```text
+-------------------+   +-------------------+   +-------------------+   +-------------------+
|     CsvSource     |   |   ParquetSource   |   | IProviderAdapter  |   |  SyntheticSource  |
+---------+---------+   +---------+---------+   +---------+---------+   +---------+---------+
          |                       |                       |                       |
          +-----------------------+-----------+-----------+-----------------------+
                                              |
                                              v
                                   [ IMarketDataSource ]
                                              |
                                              v
                                   [  SourceRegistry   ]  <--- MultiSourceConfig (JSON)
                                              |                InstrumentMapper  (JSON)
                                              v
                                 ReadBatchResult (RawMarketRecord[])
                                              |
                                              v
                                M01.02 Schema Validation & M01.03+
```

## Design Boundaries

- **Separation of concerns**: Adapters preserve raw source strings (`raw_price`, `raw_quantity`, `raw_event_type`, `raw_side`) and raw `source_timestamp` + `TimestampPrecision` without converting prices to floating-point or normalizing events.
- **No silent drops**: Malformed rows, null required fields, or corrupt provider payloads are returned in `ReadBatchResult::rejected_records` with structured `SourceError` metadata (or fail immediately under `ErrorHandlingPolicy::FailFast`).
- **RAII & no global state**: Every adapter owns its file handles, Arrow readers, or provider sessions via RAII and implements `close()` and `request_stop()`.
- **Deterministic replay**: Directory-based CSV/Parquet datasets are sorted lexicographically, `SyntheticSource` uses a seeded `std::mt19937_64`, and `SourceRegistry::run_sequential` executes enabled sources in deterministic priority + registration order.
