# M01.02 Validation Error Codes

| Error Code | Rule | Quarantine Category | Meaning |
|---|---|---|---|
| `EVENT_ACTION_UNSUPPORTED` | `event_action_rule` | `invalid_event_action` / `ambiguous_or_review_required` | Unrecognized event action |
| `EVENT_ACTION_AMBIGUOUS` | `event_action_rule` | `invalid_event_action` | Conflicting event alias |
| `REQ_MISSING_SOURCE_ID` | `required_field_rule` | `missing_required_fields` | Empty `source_id` |
| `REQ_MISSING_INSTRUMENT_ID` | `required_field_rule` | `missing_required_fields` | Both `source_instrument_id` and `internal_instrument_id` empty |
| `REQ_MISSING_TIMESTAMP` | `required_field_rule` | `missing_required_fields` | `source_timestamp` is null |
| `REQ_MISSING_EVENT_TYPE` | `required_field_rule` | `missing_required_fields` | Empty `raw_event_type` |
| `REQ_MISSING_SIDE` / `PRICE` / `QUANTITY` / `ORDER_ID` | `required_field_rule` | `missing_required_fields` | Missing event-specific mandatory field |
| `TYPE_INVALID_DECIMAL` / `TYPE_PRICE_OVERFLOW` / `TYPE_PRICE_NON_FINITE` | `data_type_rule` | `data_type_violations` | Non-numeric, NaN/Inf, or overflowing price |
| `TYPE_INVALID_QUANTITY` / `TYPE_QUANTITY_OVERFLOW` | `data_type_rule` | `data_type_violations` | Non-numeric or overflowing quantity |
| `TYPE_UNSUPPORTED_TIMESTAMP_FORMAT` / `TYPE_NEGATIVE_TIMESTAMP` | `data_type_rule` | `data_type_violations` | Unconfigured precision or negative timestamp |
| `SIDE_INVALID` / `SIDE_AMBIGUOUS` | `order_side_rule` | `invalid_order_side` | Unknown or ambiguous side |
| `PRICE_NOT_POSITIVE` / `PRICE_BELOW_MIN` / `PRICE_ABOVE_MAX` / `PRICE_PRECISION_EXCEEDED` | `price_quantity_rule` | `price_violations` | Price range or precision violation |
| `QUANTITY_NEGATIVE` / `QUANTITY_NOT_POSITIVE` / `QUANTITY_FRACTIONAL_PROHIBITED` | `price_quantity_rule` | `quantity_violations` | Quantity range or fractional violation |
| `TICK_SIZE_CONFIG_MISSING` / `TICK_SIZE_CONFIG_INVALID` / `TICK_SIZE_MISALIGNED` | `tick_size_rule` | `tick_size_violations` | Missing, non-positive, or misaligned tick size |
| `LOT_SIZE_CONFIG_MISSING` / `LOT_SIZE_CONFIG_INVALID` / `LOT_SIZE_MISALIGNED` | `lot_size_rule` | `lot_size_violations` | Missing, non-positive, or misaligned lot size |
| `CROSS_CANCEL_MISSING_REFERENCE` / `CROSS_MODIFY_MISSING_REFERENCE` / `CROSS_SNAPSHOT_MISSING_SIDE` | `cross_field_rule` | `malformed_record` | Cross-field consistency violation |
