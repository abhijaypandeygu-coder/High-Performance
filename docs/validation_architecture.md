# M01.02 Schema Validation — Architecture

## Overview

`M01.02` sits immediately downstream of `M01.01` (Source Adapters) and upstream of `M01.03` (Timestamp Normalization). It validates every `RawMarketRecord` through a deterministic 8-rule pipeline before any record can enter downstream normalization or order-book reconstruction.

```text
M01.01 RawMarketRecord[]
        |
        v
[ SchemaValidationEngine ]
   1. EventActionRule   (resolve source alias -> ADD/CANCEL/MODIFY/TRADE/SNAPSHOT)
   2. RequiredFieldRule (check mandatory & event-specific conditional fields)
   3. DataTypeRule      (safe decimal & timestamp format/overflow checks)
   4. OrderSideRule     (resolve source alias -> BUY/SELL)
   5. PriceQuantityRule (min/max bounds, positivity policy, fractional policy)
   6. TickSizeRule      (exact 128-bit scaled decimal divisibility: price % tick == 0)
   7. LotSizeRule       (exact quantity-step divisibility, snapshot aggregate exemption)
   8. CrossFieldRule    (event-specific consistency checks)
        |
        +---> VALID -------------> M01.03 Timestamp Normalization
        +---> REQUIRES_REVIEW ---> QuarantineManager (configured policy)
        +---> INVALID -----------> QuarantineManager (JSONL + reprocessing)
```

## Exact Numerical Safety
- `DecimalValue` parses prices and quantities into `(int64_t mantissa, uint8_t scale)` without `double` rounding.
- `TickSizeRule` and `LotSizeRule` use `DecimalValue::exact_divide` (128-bit scaled integer modulo) so `100.05 / 0.05 = 2001` is exact and `100.03 / 0.05` is rejected without floating-point epsilon drift.
