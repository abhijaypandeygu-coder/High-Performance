# M01.05 Event Normalization Architecture

## 1. Purpose and Position in the Ingestion Pipeline

M01.05 (`lob::ingestion::event_normalization`) transforms validated, timestamp-normalized, sequence-checked raw market records into deterministic, canonical market events with exact integer `price_ticks` and `quantity_units`. Downstream consumers—M01.06 persistence/replay and M02–M04 Limit Order Book reconstruction, execution simulation, and microstructure analytics—operate strictly on `NormalizedMarketEvent` without floating-point prices or venue-specific schemas.

## 2. End-to-End 16-Step Pipeline Flow

```mermaid
flowchart TD
    M0101["M01.01 RawMarketRecord"] --> S1
    M0102["M01.02 ValidationReport"] --> S2
    M0103["M01.03 NormalizedTimestampSet"] --> S6
    M0104["M01.04 SequenceIntegrityEventResult"] --> S3

    S1["1. Start Latency Timer & Init Result"] --> S2
    S2["2. Check Upstream M01.02 Validation"] -->|Invalid| FAIL["Record Failure + Diagnostic + Metrics"]
    S2 -->|Valid| S3
    S3["3. Check Upstream M01.04 Disposition"] -->|Exclude/Quarantine| FAIL
    S3 -->|Accept/AcceptAndFlag| S4
    S4["4. Extract Source/Provider/Feed Context"] --> S5
    S5["5. Resolve MappingProfile (Registry)"] -->|Missing| FAIL
    S5 -->|Found| S6
    S6["6. Select Primary Timestamp (Ex -> Rx -> Ing)"] -->|Required & Missing| FAIL
    S6 -->|OK| S7
    S7["7. Resolve InstrumentReference (Temporal)"] -->|Unknown/Ambiguous/Expired| FAIL
    S7 -->|Found| S8
    S8["8. Map Raw Action -> CanonicalEventType"] -->|Unknown/Unsupported| FAIL
    S8 -->|Mapped| S9
    S9["9. Dispatch to Canonical Event Mapper"] --> S10
    S10["10. SideNormalizer (Order/Book/Aggressor)"] --> S11
    S11["11. PriceNormalizer + PriceTickConverter"] --> S12
    S12["12. QuantityUnitConverter"] --> S13
    S13["13. Assemble Typed EventPayload"] -->|Error| FAIL
    S13 -->|OK| S14
    S14["14. Assemble NormalizedMarketEvent + Metadata"] --> S15
    S15["15. NormalizedEventValidator (Invariants)"] -->|Violation| FAIL
    S15 -->|Pass| S16
    S16["16. Record Metrics & Emit NormalizationResult"]
```

## 3. Source-to-Canonical Event Mapping

Each source/provider/feed combination resolves to a versioned `MappingProfile` via `MappingProfileRegistry` using deterministic specificity precedence:
1. `(source_id, provider_id, feed_id)`
2. `(source_id, provider_id, "")`
3. `(source_id, "", "")`
4. `("", "", "")` (global default)

```mermaid
flowchart LR
    RAW["RawMarketRecord.raw_event_type"] --> ETM["EventTypeMapper"]
    PROF["MappingProfile.event_actions"] --> ETM

    ETM -->|AddOrder| ADD["AddOrderMapper -> AddOrderEvent"]
    ETM -->|CancelOrder| CXL["CancelOrderMapper -> CancelOrderEvent"]
    ETM -->|ModifyOrder| MOD["ModifyOrderMapper -> ModifyOrderEvent"]
    ETM -->|Trade| TRD["TradeEventMapper -> TradeEvent"]
    ETM -->|DepthSnapshot| SNP["DepthSnapshotMapper -> DepthSnapshotEvent"]
    ETM -->|Unmapped| ERR["NormalizationErrorCode::UNKNOWN_EVENT_TYPE"]

    ADD --> VAL["NormalizedEventValidator"]
    CXL --> VAL
    MOD --> VAL
    TRD --> VAL
    SNP --> VAL
    VAL --> OUT["NormalizedMarketEvent"]
```

### Canonical Semantic Preservation Rules
- **AddOrder**: Rejects aggregate level updates unless `MappingProfile::allow_aggregate_add_orders` is explicitly `true`. Requires valid `order_id` (for non-aggregate L3), canonical `Buy`/`Sell` side, tick-aligned `price_ticks`, and strictly positive `quantity_units`.
- **CancelOrder**: Distinguishes `Full`, `Partial`, `LevelReduction`, and `Unknown` cancellation semantics. Requires `order_id` for individual-order cancels.
- **ModifyOrder**: Classifies `PriceOnly`, `QuantityOnly`, `PriceAndQuantity`, `Other`, or `Unknown`. Never fabricates `previous_price_ticks` or `previous_quantity_units` when absent in the source feed.
- **Trade**: Preserves `TradeCondition` (`Regular`, `Auction`, `Cross`, `Block`, `SpecialCondition`, `Correction`, `Cancellation`). Never maps corrections or cancellations to `Regular` trades. `AggressorSide` is mapped only from explicit source fields—never inferred from price movement.
- **DepthSnapshot**: Distinguishes L2 (`is_l3 = false`) vs L3 (`is_l3 = true`), never manufacturing synthetic order IDs for L2 levels. Detects duplicate price levels, invalid levels, and empty snapshots, while permitting zero-quantity level deletes in `IncrementalUpdate` snapshots.

## 4. Temporal Instrument Resolution

`InstrumentIdResolver` maps raw venue/provider symbols to canonical `InstrumentReference` records using versioned temporal validity windows `[valid_from_ns, valid_to_ns)`.

```mermaid
flowchart TD
    Q["InstrumentResolutionQuery\n(raw_id, internal_id, source, provider, exchange, event_time_ns)"] --> D1{"Direct Canonical ID Match?"}
    D1 -->|Yes| TV["Check Temporal Window\nvalid_from_ns <= t < valid_to_ns"]
    D1 -->|No| AL["Lookup Aliases by Symbol\nFilter by source/provider/exchange & time"]
    AL --> CNT{"Unique Active Candidate?"}
    CNT -->|0 Active| EXP{"Expired Match Exists?"}
    EXP -->|Yes| E_EXP["EXPIRED_INSTRUMENT"]
    EXP -->|No| E_UNK["UNKNOWN_INSTRUMENT"]
    CNT -->|>1 Distinct IDs| E_AMB["AMBIGUOUS_INSTRUMENT"]
    CNT -->|1 Unique ID| TV
    TV -->|Active Version Found| OK["Return InstrumentReference\n+ metadata_version"]
    TV -->|Outside Window| E_EXP
```

## 5. Exact Integer Price & Quantity Conversion

Floating-point arithmetic is strictly prohibited on the canonical hot path. All decimal parsing, scaling, and division use `lob::ingestion::validation::DecimalValue` (128-bit exact integer mantissa + scale).

```mermaid
flowchart LR
    subgraph Price Pipeline
        RP["Raw Price\n(DecimalString / Integer / ScaledInt / FixedPoint / Double)"] --> PN["PriceNormalizer\nReject NaN/Inf/Syntax/Overflow/Precision"]
        PN --> DEC_P["DecimalValue P"]
        INST_T["InstrumentReference.tick_size T"] --> PTC["PriceTickConverter\nexact_divide(P, T)"]
        DEC_P --> PTC
        PTC -->|Remainder != 0| OFF_T["PRICE_OFF_TICK_GRID\n(Never Silently Rounds)"]
        PTC -->|Overflow int64| OVF_T["TICK_CONVERSION_OVERFLOW"]
        PTC -->|Exact| PT["int64_t price_ticks"]
    end

    subgraph Quantity Pipeline
        RQ["Raw Quantity\n(Integer / DecimalString / ScaledInt / LotBased / Contract)"] --> QUC["QuantityUnitConverter\nScale + Lot + MinIncrement + Event Rules"]
        INST_Q["InstrumentReference\n(quantity_scale, lot_size, min_inc, multiplier)"] --> QUC
        QUC -->|Off Lot Grid| OFF_L["QUANTITY_OFF_LOT_GRID"]
        QUC -->|Precision Loss| LOSS["QUANTITY_PRECISION_LOSS"]
        QUC -->|Exact| QU["int64_t quantity_units"]
    end
```

## 6. Observability & Persistence

- **`EventNormalizationMetrics`**: Tracks global, per-source, per-instrument, and per-event-type counters plus a bounded-memory ring buffer (`latency_window_capacity`, default 4096) for min/max/mean/p50/p95/p99 processing latency.
- **`EventNormalizationReporter`**:
  - `export_events_jsonl`: Writes canonical `NormalizedMarketEvent` records as newline-delimited JSON with integer `price_ticks` and `quantity_units`.
  - `export_diagnostics_jsonl`: Writes metrics summary and per-record failure/warning diagnostics.
  - `export_events_parquet`: When compiled with `-DLOB_ENABLE_PARQUET=ON` (`LOB_HAS_PARQUET=1`), writes Apache Parquet tables where `price_ticks` and `quantity_units` are stored as authoritative `int64` columns (never display strings).
