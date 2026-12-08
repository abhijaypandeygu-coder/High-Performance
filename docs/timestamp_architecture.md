# M01.03 Timestamp Normalization — Architecture

## Overview

`M01.03` consumes validated `RawMarketRecord`s from `M01.02` and produces `NormalizedTimestampSet` outputs containing three distinct UTC epoch-nanosecond timestamps:

1. **Exchange Timestamp**: Event time assigned by the exchange or market-data source.
2. **Receive Timestamp**: Optional receipt time from the provider gateway, client network, or feed handler (never fabricated from exchange time when unavailable).
3. **Local Ingestion Timestamp**: Application-boundary capture using UTC `system_clock` alongside `steady_clock` monotonic time for elapsed-duration measurement.

## Processing Pipeline

1. Capture local ingestion boundary time (`IngestionClock::capture`).
2. Extract exchange timestamp (`ExchangeTimestampExtractor`) and record `TimestampProvenance`.
3. Convert exchange timestamp to UTC epoch nanoseconds (`TimestampUnitConverter` for numeric epochs; `TimezoneConverter` with cached C++20 `std::chrono::locate_zone` for ISO 8601 + IANA timezones).
4. Extract and convert optional receive timestamp (`ReceiveTimestampExtractor`).
5. Validate consistency (`TimestampConsistencyValidator`): future skew, historical bounds, delivery delay, ingestion delay, and per-source regressions.
6. Preserve `OriginalTimestamp` and `TimestampTransformationHistory` for downstream `M01.04`, `M01.05`, and `M01.06`.
