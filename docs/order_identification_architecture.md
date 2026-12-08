# M05.01 | Order Identification — Architecture

## Overview

M05.01 (`lob::order_lifecycle::identity`) establishes deterministic order identification and cross-system ID correlation across M03, M04, and M05:

- **`InternalOrderId`**: Monotonic 64-bit wrapper (`order_book::core::OrderId`) with overflow detection, never reused within an engine instance.
- **`ClientOrderId` & Scoped Uniqueness**: Validated for length/characters and scoped by `ClientNamespaceScope` (`PerClient`, `PerAccount`, `PerStrategy`, `PerSession`, `Global`), with configurable `MissingClientIdPolicy` (`Reject`, `GenerateGatewayId`, `Optional`).
- **`VenueOrderId` & Cross-System Mappings**: Scoped by `(venue_id, session_id, value)` with idempotent duplicate-acknowledgement handling and conflict rejection, plus `register_external_mapping`, `register_replacement`, and parent-child tracking.
- **Reuse Policy & Tombstones**: Supports `NeverReuse`, `ReuseAfterTerminalState`, and `ReuseAfterRetentionPeriod` with `IdentityTombstone` persistence.
- **Atomic Snapshot Recovery**: `save_snapshot()` / `load_snapshot()` atomically persist and restore counter state, active identities, and tombstones.
