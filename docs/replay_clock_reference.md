# Replay Clock Reference (M02.02)

## Configuration (`ReplayClockConfiguration`)

Loaded and validated by `ReplayClockConfigLoader` (`src/replay/clock/replay_clock_config.hpp`), with canonical SHA-256 fingerprinting:

| Field | Type | Description |
| --- | --- | --- |
| `mode` | `ReplayMode` | `RealTime`, `Accelerated`, `SlowMotion`, `Step`, `MaxThroughput` |
| `speed` | `ReplaySpeed` | Rational `{numerator, denominator}` (`> 0`, within configured min/max bounds) |
| `sim_time_policy` | `SimulationTimePolicy` | `EventTimeFollowing`, `ExplicitInitialization`, `ControlledManual` |
| `missing_timestamp_policy` | `MissingTimestampPolicy` | `Reject`, `Skip`, `HoldLastValid`, `Fallback` |
| `regression_policy` | `TimestampRegressionPolicy` | `Fail`, `HoldLastValid`, `WarnAndContinue` |

Sample configuration: `config/replay/replay_clock_config.json`.

## Eligibility Contract for M02.05

`IReplayClock::poll_next()` and `IReplayClock::advance_if_eligible()` return `EventEligibility`:

- `eligible` (`bool`): `true` when the next event at `next_ordinal` is ready for dispatch.
- `next_ordinal` (`uint64_t`): Deterministic ordinal in `OrderingResult::ordered_events`.
- `event_timestamp_ns` (`int64_t`): Event timestamp in nanoseconds.
- `current_simulation_time_ns` (`int64_t`): Current virtual simulation time.
- `target_simulation_time_ns` (`int64_t`): Target simulation time for this event.
- `wall_deadline` (`std::chrono::steady_clock::time_point`): Wall-clock deadline when not yet eligible.
- `is_paused` (`bool`): Whether the clock is currently paused.
- `is_step_triggered` (`bool`): Whether eligibility was granted by a step command.

`M02.05` polls `poll_next()` or calls `advance_if_eligible()` in a loop until `state() == ReplayClockState::Completed`.

## Diagnostics (`ReplayClockDiagnosticsSnapshot`)

`ReplayClock::diagnostics_snapshot()` exposes:
- Current `state`, `mode`, `speed`, `current_simulation_time_ns`, `next_ordinal`, `total_events`
- Cumulative `total_wall_wait_ns`, `total_paused_ns`, `max_lateness_ns`, `overdue_events`
- Counters: `step_count`, `pause_count`, `resume_count`
- `speed_history` (`std::vector<SpeedChangeRecord>`)

## OS Timer Limitations

On Windows and general-purpose OSes, `std::this_thread::sleep_until` / OS scheduler ticks have ~0.5ms–15ms granularity. `ReplayClock` itself never sleeps; it returns `wall_deadline` in `EventEligibility` so `M02.05` can choose between OS sleep, hybrid spin-wait, or `FakeWallClockProvider` for deterministic zero-sleep testing.
