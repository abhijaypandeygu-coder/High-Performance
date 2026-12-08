# M01.05 Event Normalization Reference

## 1. Error Codes (`NormalizationErrorCode`)

| Category | Error Code | Trigger Condition |
|---|---|---|
| **Profile** | `MISSING_MAPPING_PROFILE` | No `MappingProfile` matched `(source_id, provider_id, feed_id)` or default. |
| **Profile** | `INVALID_MAPPING_PROFILE` | Profile failed schema/alias validation during load. |
| **Event Type** | `MISSING_EVENT_TYPE` | Source event action field is empty. |
| **Event Type** | `UNKNOWN_EVENT_TYPE` | Source action string not present in `MappingProfile::event_actions`. |
| **Event Type** | `AMBIGUOUS_EVENT_TYPE` | Conflicting action mapping detected. |
| **Event Type** | `UNSUPPORTED_EVENT_TYPE` | Action mapped to `CanonicalEventType::Unknown`. |
| **Instrument** | `UNKNOWN_INSTRUMENT` | Neither canonical ID nor qualified alias matched. |
| **Instrument** | `AMBIGUOUS_INSTRUMENT` | Multiple active instruments matched the same alias query. |
| **Instrument** | `EXPIRED_INSTRUMENT` | Instrument/alias existed but is inactive at `primary_event_time_ns`. |
| **Instrument** | `MISSING_INSTRUMENT_METADATA` | Required reference fields missing (e.g., tick/lot metadata). |
| **Instrument** | `METADATA_VERSION_UNAVAILABLE` | Requested instrument metadata version could not be resolved. |
| **Side** | `MISSING_SIDE` | Required side field is empty. |
| **Side** | `INVALID_SIDE` | Raw side token not in `side_mapping` / `book_side_mapping`. |
| **Side** | `AMBIGUOUS_SIDE` | Conflicting side alias in profile. |
| **Side** | `INVALID_AGGRESSOR_SIDE` | Raw aggressor token not in `aggressor_side_mapping`. |
| **Price** | `MISSING_PRICE` | Required price field is empty. |
| **Price** | `INVALID_PRICE` | Malformed numeric syntax. |
| **Price** | `NON_FINITE_PRICE` | Upstream double or string is `NaN` or `Inf`. |
| **Price** | `NEGATIVE_PRICE_PROHIBITED` | Negative price when `require_positive_price` is true and `allow_negative_prices` is false. |
| **Price** | `PRICE_OVERFLOW` | Parsed price exceeds 128-bit `DecimalValue` range. |
| **Price** | `PRICE_PRECISION_EXCEEDED` | Decimal places exceed `PriceFieldConfig::max_decimal_places`. |
| **Price** | `INVALID_TICK_SIZE` | Instrument `tick_size` is zero or negative. |
| **Price** | `PRICE_OFF_TICK_GRID` | `P / T` is not an exact integer (no silent rounding). |
| **Price** | `TICK_CONVERSION_OVERFLOW` | `price_ticks` exceeds `int64_t` range. |
| **Quantity** | `MISSING_QUANTITY` | Required quantity field is empty. |
| **Quantity** | `INVALID_QUANTITY` | Malformed quantity syntax. |
| **Quantity** | `NEGATIVE_QUANTITY` | Quantity is strictly negative. |
| **Quantity** | `ZERO_QUANTITY_PROHIBITED` | Zero quantity on event types requiring positive quantity. |
| **Quantity** | `FRACTIONAL_QUANTITY_PROHIBITED` | Fractional quantity when `allow_fractional_quantity` is false. |
| **Quantity** | `INVALID_LOT_SIZE` | Instrument `lot_size` is zero or negative. |
| **Quantity** | `QUANTITY_OFF_LOT_GRID` | Quantity is not an exact multiple of `lot_size` (unless exempt). |
| **Quantity** | `QUANTITY_BELOW_MINIMUM` | Quantity is below `minimum_quantity_increment`. |
| **Quantity** | `QUANTITY_PRECISION_LOSS` | Scaling to `quantity_scale` would truncate fractional digits. |
| **Quantity** | `QUANTITY_OVERFLOW` | Scaled `quantity_units` exceeds `int64_t` range. |
| **Payload** | `MISSING_ORDER_ID` | Order ID missing for L3 `AddOrder`, `ModifyOrder`, or individual `CancelOrder`. |
| **Payload** | `AGGREGATE_EVENT_REJECTED` | Aggregate `AddOrder` received when `allow_aggregate_add_orders` is false. |
| **Payload** | `INVALID_CANCELLATION_SEMANTICS` | Unmapped or inconsistent cancel semantics. |
| **Payload** | `INVALID_MODIFICATION_PAYLOAD` | Modify event lacks both new price and new quantity, or has invalid semantics. |
| **Payload** | `INVALID_TRADE_CONDITION` | Unmapped trade condition token. |
| **Payload** | `INVALID_SNAPSHOT_LEVEL` | Malformed bid/ask level in `DepthSnapshot`. |
| **Payload** | `DUPLICATE_SNAPSHOT_LEVEL` | Duplicate price level on the same side of an L2 snapshot. |
| **Payload** | `EMPTY_SNAPSHOT` | Snapshot contains neither bid nor ask levels. |
| **General** | `INVALID_TIMESTAMP` | `require_valid_timestamp` is true and no timestamp domain is valid. |
| **General** | `MISSING_REQUIRED_FIELD` | Mandatory canonical field missing. |
| **General** | `INVARIANT_VIOLATION` | Post-mapping `NormalizedEventValidator` check or upstream gate failed. |

## 2. Configuration Files

- **`config/event_normalization.json`**: Defines `config_version` and `profiles[]` (`profile_id`, `version`, `source_id`, `provider_id`, `feed_id`, `case_insensitive_matching`, `allow_aggregate_add_orders`, `is_l3_feed`, `event_actions`, `side_mapping`, `book_side_mapping`, `aggressor_side_mapping`, `trade_condition_mapping`, `cancellation_semantics_mapping`, `modification_semantics_mapping`, `price_config`, `quantity_config`, `fields`).
- **`config/instrument_reference.json`**: Defines `catalog_version` and `instruments[]` (`instrument_id`, `venue_id`, `symbol`, `asset_class`, `instrument_type`, `currency`, `tick_size`, `quantity_unit`, `quantity_scale`, `lot_size`, `minimum_quantity_increment`, `contract_multiplier`, `require_positive_price`, `allow_fractional_quantity`, `valid_from_ns`, `valid_to_ns`, `metadata_version`, `aliases[]`).

## 3. Public C++ API (`namespace lob::ingestion::event_normalization`)

### Core Entry Points
- `MappingProfileRegistry`: `load_from_file`, `load_from_json`, `register_profile`, `resolve(source_id, provider_id, feed_id)`.
- `InstrumentIdResolver`: `load_from_file`, `load_from_json`, `register_instrument`, `register_alias`, `resolve(InstrumentResolutionQuery)`.
- `EventNormalizationCoordinator`:
  - `normalize_record(record, validation_report, timestamps, sequence_result, record_index)` -> `NormalizationResult`
  - `normalize_batch(records, validation_reports, timestamps, sequence_results, starting_record_index)` -> `BatchNormalizationResult`
  - `metrics()` -> `const EventNormalizationMetrics&`
  - `diagnostics()` -> `const std::vector<NormalizationDiagnosticEntry>&`
- `EventNormalizationMetrics`: `snapshot()`, `for_source(id)`, `for_instrument(id)`, `for_event_type(type)`, `to_json()`, `reset()`.
- `EventNormalizationReporter`: `event_to_json`, `diagnostic_to_json`, `export_events_jsonl`, `export_diagnostics_jsonl`, `export_events_parquet`.

### Component APIs
- `SideNormalizer`: `normalize_order_side`, `normalize_book_side`, `normalize_aggressor_side`, `normalize`.
- `PriceNormalizer`: `normalize`, `normalize_integer`, `normalize_scaled_integer`, `normalize_fixed_point`, `normalize_double`.
- `PriceTickConverter`: `convert`, `normalize_and_convert`, `ticks_to_decimal_string`.
- `QuantityUnitConverter`: `convert`, `convert_integer`, `convert_decimal`, `units_to_decimal_string`.
- `EventTypeMapper`, `AddOrderMapper`, `CancelOrderMapper`, `ModifyOrderMapper`, `TradeEventMapper`, `DepthSnapshotMapper`, `NormalizedEventValidator`.

## 4. Downstream Contracts

### M01.06 Event Persistence & Replay
- Persists `NormalizedMarketEvent` streams using `price_ticks` (`int64_t`) and `quantity_units` (`int64_t`) as authoritative numeric columns; display strings are strictly derived via `PriceTickConverter::ticks_to_decimal_string` / `QuantityUnitConverter::units_to_decimal_string`.
- Preserves `event_id`, `primary_event_time_ns`, `timestamps` (all three domains), `sequence` (`scope_id`, `continuity_state`, `has_gap`, `payload_fingerprint`), and `normalization` (`mapping_profile_id`, `mapping_profile_version`, `instrument_metadata_version`) for bit-exact deterministic replay.

### M02–M04 LOB Reconstruction, Execution & Microstructure Research
- Consumes `NormalizedMarketEvent::payload` (`std::variant<AddOrderEvent, CancelOrderEvent, ModifyOrderEvent, TradeEvent, DepthSnapshotEvent>`) directly in integer tick/unit space.
- `ModifyOrderEvent` never fabricates missing previous price/quantity; the LOB engine resolves prior state from its live order table.
- `TradeEvent::is_correction_or_cancellation` is explicitly flagged so trade-through / volume / OFI analytics exclude busts and corrections unless explicitly requested.
- `DepthSnapshotEvent::is_l3` distinguishes L2 aggregate book resets from L3 order-by-order book snapshots.

## 5. Known Limitations

1. **Parquet Export**: Requires configuring CMake with `-DLOB_ENABLE_PARQUET=ON` (Apache Arrow + Parquet C++ installed). When disabled, `export_events_parquet` returns `NORM_PARQUET_DISABLED`.
2. **Thread Safety**: `EventNormalizationCoordinator` and `EventNormalizationMetrics` are designed for single-threaded per-partition/per-worker ownership without internal mutex locks on the hot path.
3. **Diagnostic Buffer Cap**: In-memory diagnostics in `EventNormalizationCoordinator` are bounded by `max_diagnostic_entries` (default `10000`) to guarantee bounded memory on malformed feeds; full counts remain exact in `EventNormalizationMetrics`.
4. **No Silent Rounding**: Off-tick prices (`PRICE_OFF_TICK_GRID`) and off-lot quantities (`QUANTITY_OFF_LOT_GRID`) are always rejected; there is intentionally no rounding mode.
