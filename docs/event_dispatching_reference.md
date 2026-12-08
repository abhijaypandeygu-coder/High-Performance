# Event Dispatching Reference (M02.05)

## Namespace & CMake Target

- **Namespace**: `lob::replay::dispatch`
- **CMake Library Target**: `lob_replay_dispatch` (links `PUBLIC lob_replay_checkpointing`)
- **Primary Header**: `src/replay/dispatch/event_dispatcher.hpp`
- **Default Config**: `config/replay/event_dispatch_config.json`

## Key Interfaces (`event_dispatch_interfaces.hpp`)

### `IEventHandler`
Downstream consumer interface:
- `std::string handler_id() const` — Unique stable identifier.
- `std::string handler_name() const` — Human-readable name for logging/metrics.
- `HandlerResult handle_event(const NormalizedMarketEvent& event, const EventContext& context)` — Processes a single event synchronously.
- `bool is_back_pressured() const` — Optional back-pressure signal (default `false`).
- `void reset()` — Optional state reset hook.

### `IEventDispatcher`
- `DispatchResult dispatch(const NormalizedMarketEvent& event, const EventContext& context)`
- `bool is_halted() const`
- `DispatchMetricsSnapshot metrics() const`
- `void reset()`

### `IBackPressureController`
- `BackPressureState evaluate(std::size_t current_queue_depth, bool handler_back_pressured)`
- `BackPressureState current_state() const`
- `void reset()`

### `IInvalidEventQuarantine`
- `Result<void> quarantine(const InvalidEventRecord& record)`
- `QuarantineSummary summary() const`
- `Result<void> flush()`

## Configuration (`EventDispatchConfig`)

| Field | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `error_policy` | `ErrorPolicy` | `QuarantineAndContinue` | `FailFast`, `QuarantineAndContinue`, or `SkipAndLog`. |
| `back_pressure_policy` | `BackPressurePolicy` | `Block` | `Block`, `SlowDown`, or `FailFast`. |
| `execution_mode` | `HandlerExecutionMode` | `Synchronous` | Synchronous deterministic execution. |
| `high_watermark_queue_depth` | `uint64_t` | `1024` | Queue depth threshold entering `HighWatermark`/`Blocked`. |
| `low_watermark_queue_depth` | `uint64_t` | `256` | Queue depth threshold recovering to `Normal`. |
| `max_handler_execution_ns` | `uint64_t` | `50000000` | Soft latency budget per handler invocation (50 ms). |
| `allow_unhandled_events` | `bool` | `true` | Whether events with no matching handler succeed or return `NoHandlerRegistered`. |
| `enable_validation` | `bool` | `true` | Run `InvalidEventValidator` prior to routing. |
| `quarantine_directory` | `string` | `"data/quarantine/dispatch"` | Base directory for quarantined event artifacts. |
| `run_id` | `string` | `"default_dispatch_run"` | Run identifier used to namespace quarantine output (`run_<run_id>`). |
| `fail_on_duplicate_handler_id` | `bool` | `true` | Reject duplicate `handler_id` registrations. |

## Quarantine Artifacts

When `InvalidEventQuarantine` persists records to `<quarantine_directory>/run_<run_id>/`:
- `invalid_events.jsonl` — Newline-delimited JSON of `InvalidEventRecord` entries.
- `manifest.json` — Run metadata, schema version, total quarantined count, and counts by reason.
- `quarantine_index.json` — Secondary lookup indices by `event_id`, `replay_sequence`, and `reason`.

## Build, Test & Benchmark Commands

```powershell
# Configure & build
cmake -B build -G Ninja
cmake --build build -j 16

# Run all 22 CTest suites (including lob_dispatch_unit_tests & lob_dispatch_integration_tests)
ctest --test-dir build --output-on-failure

# Run dispatch benchmarks
.\build\lob_dispatch_benchmarks.exe --benchmark_min_time=0.5s
```
