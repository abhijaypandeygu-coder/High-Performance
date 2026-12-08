# Replay Clock Architecture (M02.02)

## Overview

`lob::replay::clock` provides deterministic, drift-free time control and event eligibility gating between `M02.01` (`OrderingEngine` / `OrderingResult`) and `M02.05` (event dispatch). `ReplayClock` never dispatches or mutates events; it evaluates when the next ordered event is eligible based on simulation time, replay speed, and wall-clock deadlines.

## Three-Clock Separation

The replay clock strictly separates three time domains:

```mermaid
flowchart LR
    ET["Event Timestamp (ns)<br/>Immutable historical exchange/recv time"] --> STM["SimulationTimeManager"]
    STM --> ST["Simulation Time (ns)<br/>Monotonic virtual replay clock"]
    WC["Wall Clock (IWallClockProvider)<br/>steady_clock or FakeWallClockProvider"] --> RP["ReplayPacer"]
    ST --> RP
    RP --> EL["EventEligibility<br/>eligible, wall_deadline, sim_time"]
```

1. **Event Timestamp (`event_timestamp_ns`)**: Historical timestamp from `OrderedEvent::event`.
2. **Simulation Time (`current_simulation_time_ns`)**: Virtual replay clock managed by `SimulationTimeManager` according to `SimulationTimePolicy`, `MissingTimestampPolicy`, and `TimestampRegressionPolicy`.
3. **Wall Clock (`IWallClockProvider`)**: Real or simulated monotonic wall-clock (`SteadyWallClockProvider` or `FakeWallClockProvider`).

## State Machine

```mermaid
stateDiagram-v2
    [*] --> Initialized
    Initialized --> Ready : initialize / construct
    Ready --> Running : start() [non-Step]
    Ready --> Paused : start() [Step mode]
    Running --> Paused : pause()
    Paused --> Running : resume()
    Paused --> StepPending : step_one / step_events / step_timestamp_group
    StepPending --> Paused : step quota exhausted
    Running --> Completed : all events processed
    Paused --> Completed : all events processed
    StepPending --> Completed : all events processed
    Running --> Stopped : stop()
    Paused --> Stopped : stop()
    StepPending --> Stopped : stop()
    Running --> Error : unrecoverable error
    Paused --> Error : unrecoverable error
```

## Drift-Free Pacing

`ReplayPacer` computes each event's wall-clock deadline from a stable `(sim_anchor_ns, wall_anchor_tp)` pair using 128-bit integer rational arithmetic (`numerator / denominator`), avoiding cumulative rounding drift:

```mermaid
flowchart TD
    A["Anchor: (sim_anchor_ns, wall_anchor_tp)"] --> B["delta_sim = event_sim_ns - sim_anchor_ns"]
    B --> C["wall_offset_ns = (delta_sim * denominator) / numerator (128-bit)"]
    C --> D["wall_deadline = wall_anchor_tp + wall_offset_ns"]
    D --> E{"wall_now >= wall_deadline?"}
    E -- Yes --> F["Eligible (record lateness if overdue)"]
    E -- No --> G["Not eligible (wait until wall_deadline)"]
```

Re-anchoring occurs only on `start()`, `resume()`, and `set_speed()`, ensuring paused wall-clock time never advances simulation time.
