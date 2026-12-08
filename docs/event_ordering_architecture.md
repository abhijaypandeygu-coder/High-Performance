# Deterministic Event Ordering Architecture (M02.01)

## Overview

M02.01 (`lob::replay::ordering`) transforms an unordered or multi-source stream of M01.05 `NormalizedMarketEvent` records into a strictly deterministic, replay-ready sequence (`OrderingResult`) suitable for M02.02 and downstream limit order book simulation.

## Pipeline Architecture

```mermaid
flowchart TD
    A["Input: vector<NormalizedMarketEvent>"] --> B["OrderingConfigLoader::validate"]
    B -->|Invalid| F["Return OrderingResult (ok=false, Fatal)"]
    B -->|Valid| C["EventOrderValidator::validate_pre_order"]
    C -->|Fatal / FailFast| F
    C -->|Pass| D["IEventOrderingPolicy::precompute_keys"]
    D --> E{"Filter & Partition"}
    E -->|Rejected| R["OrderingResult::rejected_events"]
    E -->|Unresolved| U["OrderingResult::unresolved_events"]
    E -->|Accepted| G["std::stable_sort with IEventOrderingPolicy::compare + EventTieBreaker"]
    G --> H["EventOrderValidator::validate_post_order"]
    H --> I["DeterministicSequenceAssigner::assign"]
    I --> J["OrderingResult (ordered_events, decisions, diagnostics, summary)"]
```

## Key Components

- **`OrderingEngine`** (`src/replay/ordering/ordering_engine.hpp`, `.cpp`): Top-level orchestrator executing configuration validation, pre-order validation, key precomputation, `std::stable_sort`, post-order validation, deterministic ordinal assignment, and structured `spdlog` summary logging.
- **`OrderingConfigLoader`** (`src/replay/ordering/ordering_config.hpp`, `.cpp`): Loads and validates JSON configurations (`nlohmann::json`) and computes a canonical SHA-256 `configuration_fingerprint`.
- **`SourcePriorityResolver`** (`src/replay/ordering/source_priority_resolver.hpp`, `.cpp`): Maps `source_id` to numeric priority (lower integer = higher priority) and applies `UnknownSourcePolicy`.
- **`EventTieBreaker`** (`src/replay/ordering/event_tie_breaker.hpp`, `.cpp`): Implements a configurable, strict-weak-ordering tie-breaking hierarchy independent of memory addresses or unordered containers.
- **`IEventOrderingPolicy`** (`src/replay/ordering/ordering_policy.hpp`):
  - `SequenceOrderingPolicy` (`SequenceFirst`)
  - `TimestampOrderingPolicy` (`TimestampFirst`)
  - `CompositeOrderingPolicy` (`Composite`)
- **`EventOrderValidator`** (`src/replay/ordering/event_order_validator.hpp`, `.cpp`): Performs pre-order and post-order invariant checks (timestamp/sequence regressions, duplicate sequences/keys, cross-source conflicts, unresolved ties, invalid priorities).
- **`DeterministicSequenceAssigner`** (`src/replay/ordering/deterministic_sequence_assigner.hpp`, `.cpp`): Assigns contiguous `output_ordinal` values starting from `initial_ordinal` while preserving `original_input_ordinal` and `sequence_number`.

## Determinism Guarantees

```mermaid
sequenceDiagram
    participant Caller
    participant Engine as OrderingEngine
    participant Policy as IEventOrderingPolicy
    participant Tie as EventTieBreaker
    participant Assigner as DeterministicSequenceAssigner

    Caller->>Engine: order(events)
    Engine->>Policy: precompute_keys(events)
    Policy-->>Engine: vector<OrderingKeyEntry>
    Engine->>Engine: std::stable_sort(entries, Policy::compare + Tie)
    Engine->>Assigner: assign(ordered_entries, ordered_events, decisions)
    Assigner-->>Engine: contiguous output_ordinal [initial_ordinal..]
    Engine-->>Caller: OrderingResult
```

1. **No pointer/address dependence**: `EventTieBreaker` compares only deterministic value fields (`source_priority`, `source_id`, `sequence_number`, `feed_id`, `instrument_id`, `source_record_id`, `original_input_ordinal`).
2. **Stable sorting**: `std::stable_sort` preserves relative input order when all configured keys and tie-breakers are equal.
3. **Canonical configuration fingerprint**: SHA-256 hash over normalized configuration fields ensures reproducible provenance.
