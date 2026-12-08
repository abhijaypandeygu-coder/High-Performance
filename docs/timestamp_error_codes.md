# M01.03 Timestamp Error & Anomaly Codes

| Code | Severity | Meaning |
|---|---|---|
| `TS_MISSING_EXCHANGE` | `ERROR` | Required exchange timestamp is unavailable |
| `TS_MISSING_REQUIRED_RECEIVE` | `ERROR` | Receive timestamp enabled & required but missing |
| `TS_RECEIVE_MISSING_OPTIONAL` | `INFO` | Optional receive timestamp not supplied by source |
| `TS_UNIT_OVERFLOW` | `FATAL` | Integer overflow during epoch-unit multiplication |
| `TS_UNIT_CONVERSION_ERROR` | `ERROR` | Unknown unit (inference disabled) or disallowed negative epoch |
| `TS_TIMEZONE_ERROR` | `ERROR` | Invalid ISO 8601 syntax, invalid IANA timezone, or missing timezone config |
| `TS_TIMEZONE_AMBIGUOUS` | `ERROR` / `WARNING` | DST fall-back ambiguous local time (rejected or resolved by policy) |
| `TS_TIMEZONE_NONEXISTENT` | `ERROR` | DST spring-forward nonexistent local time |
| `TS_HISTORICAL_OUT_OF_RANGE` | `WARNING` | Exchange timestamp precedes `min_valid_epoch_sec` |
| `TS_FUTURE_SKEW` | `ERROR` / `WARNING` | Exchange timestamp exceeds wall clock + `max_future_skew_ms` |
| `TS_NEGATIVE_DELIVERY_DELAY` | `WARNING` / `ERROR` | `t_receive - t_exchange < 0` |
| `TS_EXCESSIVE_DELIVERY_DELAY` | `WARNING` | `t_receive - t_exchange > max_observed_delivery_delay_ms` |
| `TS_EXCHANGE_REGRESSION` / `TS_RECEIVE_REGRESSION` | `WARNING` | Monotonic regression within source stream |
