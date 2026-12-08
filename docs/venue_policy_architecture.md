# M04.06 | Venue Policy Hooks — Architecture

## Overview

M04.06 (`lob::matching_engine::venue_policy`) provides a deterministic, versioned venue-policy framework separating exchange/venue rules from matching-engine mechanics:

- **Configurable `VenueProfile` & SHA-256 Fingerprinting**: `VenueProfileLoader` parses and validates JSON profiles (`schema_version`, `supported_order_types`, `supported_tif`, `self_trade_prevention`, `price_band`, `matching`, `session`) and computes a deterministic SHA-256 fingerprint. Invalid candidates are rejected without modifying the active profile.
- **TIF & Expiration**: Supports `GTC`, `IOC`, `FOK`, `DAY`, and `GTD`, validating `GTD` expiration timestamps and `DAY` session identifiers.
- **Self-Trade Prevention (STP)**: Fill-time `evaluate_stp()` compares `OrderIdentityMetadata` under `Account`, `Trader`, `Strategy`, or `AccountAndTrader` scopes and returns `CancelAggressing`, `CancelResting`, `CancelBoth`, `DecrementBoth`, or `Allow` with zero trade generation for prevented quantities.
- **Exact Price-Band Protection**: Integer-tick and `__int128` percentage band validation with configurable `Inclusive`/`Exclusive` boundaries and explicit missing-reference policies.
