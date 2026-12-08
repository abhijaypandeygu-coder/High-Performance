# M01.01 Error Handling & Reliability

## Structured Error Model

All errors are represented by `lob::ingestion::sources::SourceError` and returned via `Result<T>` / `Result<void>` rather than exceptions for normal control flow.

### Error Categories (`ErrorCategory`)
1. `Configuration` — Invalid JSON, missing required config fields, duplicate source IDs, invalid batch size, unsupported encoding.
2. `FileAccess` — Missing file/directory, permission failure, unreadable or corrupted Parquet file.
3. `Parsing` — Unclosed CSV quotes, column count mismatch, malformed provider payload.
4. `Schema` — Empty CSV file, missing required columns, unsupported Arrow column type, null value in required Parquet field.
5. `Provider` — Rate-limit (429), provider downtime (503).
6. `Authentication` — Invalid credentials, expired token, missing env var.
7. `Network` — Connection failure, timeout, exhausted reconnect attempts.
8. `InstrumentMapping` — Unknown symbol, ambiguous mapping, duplicate/conflicting mapping config.
9. `Resource` — Resource exhaustion.
10. `Internal` — Invalid adapter lifecycle state transitions.

### Error Severity (`ErrorSeverity`)
- `RecoverableRecord`: Single record/row is malformed or has a null required field; quarantined in `ReadBatchResult::rejected_records` unless `ErrorHandlingPolicy::FailFast` is active.
- `TemporaryProvider`: Transient rate-limit, timeout, or disconnect that can be retried or reconnected.
- `FatalSource`: Source cannot continue (e.g., missing file, corrupt Parquet metadata); transitions source to `SourceState::Failed`.
- `ConfigurationIntervention`: Invalid configuration or credentials requiring user fix.
