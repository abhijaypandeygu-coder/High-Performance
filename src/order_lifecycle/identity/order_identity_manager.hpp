#pragma once

#include <cstdint>
#include <filesystem>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "order_lifecycle/identity/identity_types.hpp"

namespace lob::order_lifecycle::identity {

/// Centralized deterministic order-identification, cross-system mapping,
/// reuse-policy enforcement, and atomic snapshot recovery manager (M05.01).
class OrderIdentityManager {
public:
    explicit OrderIdentityManager(OrderIdentityConfig config = {});

    /// Validates client ID, enforces reuse/uniqueness policy, allocates a monotonic
    /// InternalOrderId, and registers the identity atomically.
    OrderIdentityResult register_order(
        ClientOrderId client_order_id,
        std::int64_t created_at_ns,
        std::optional<InternalOrderId> parent_internal_id = std::nullopt,
        std::optional<InternalOrderId> original_internal_id = std::nullopt);

    /// Registers a replacement order linked to an existing original_internal_id.
    OrderIdentityResult register_replacement(
        InternalOrderId original_internal_id,
        ClientOrderId new_client_order_id,
        std::int64_t created_at_ns);

    /// Correlates a venue-assigned order ID with an internal order ID.
    /// Exact duplicate re-registration is idempotent; conflicts are rejected.
    OrderIdentityResult register_venue_id(
        InternalOrderId internal_id,
        VenueOrderId venue_order_id);

    /// Registers an arbitrary cross-system external mapping.
    OrderIdentityResult register_external_mapping(
        InternalOrderId internal_id,
        const std::string& namespace_name,
        const std::string& external_id,
        const std::string& external_system,
        const std::string& session_id,
        std::int64_t timestamp_ns);

    /// Marks an order terminal and records an identity tombstone for reuse policy.
    OrderIdentityResult mark_terminal(
        InternalOrderId internal_id,
        std::int64_t terminal_timestamp_ns);

    std::optional<OrderIdentityRecord> find_by_internal_id(InternalOrderId id) const;
    std::optional<InternalOrderId> resolve_client_id(const ClientOrderId& cid) const;
    std::optional<InternalOrderId> resolve_venue_id(
        const std::string& venue_id,
        const std::string& session_id,
        const std::string& venue_order_value) const;
    std::optional<InternalOrderId> resolve_external_mapping(
        const std::string& namespace_name,
        const std::string& external_id,
        const std::string& session_id) const;
    std::vector<OrderIdMapping> mappings_for_order(InternalOrderId id) const;
    std::vector<InternalOrderId> children_of(InternalOrderId parent_id) const;

    std::size_t active_identity_count() const noexcept { return identities_.size(); }
    order_book::core::OrderId next_internal_id() const noexcept { return next_internal_id_; }
    void set_next_internal_id_for_test(order_book::core::OrderId v) noexcept {
        next_internal_id_ = v;
        exhausted_ = false;
    }

    OrderIdentityResult save_snapshot(const std::filesystem::path& path) const;
    OrderIdentityResult load_snapshot(const std::filesystem::path& path);

private:
    std::string build_scoped_client_key(const ClientOrderId& cid) const;
    std::string build_scoped_venue_key(
        const std::string& venue_id,
        const std::string& session_id,
        const std::string& value) const;
    std::string build_external_key(
        const std::string& ns,
        const std::string& session_id,
        const std::string& ext_id) const;
    bool is_valid_client_id_chars(const std::string& s) const noexcept;

    OrderIdentityConfig config_;
    order_book::core::OrderId next_internal_id_{1};
    bool exhausted_{false};
    std::uint64_t next_gateway_id_{1};
    std::uint64_t next_mapping_id_{1};

    std::unordered_map<order_book::core::OrderId, OrderIdentityRecord> identities_;
    std::unordered_map<std::string, order_book::core::OrderId> client_index_;
    std::unordered_map<std::string, order_book::core::OrderId> venue_index_;
    std::unordered_map<std::string, order_book::core::OrderId> external_index_;
    std::unordered_map<order_book::core::OrderId, std::vector<OrderIdMapping>> mappings_by_order_;
    std::unordered_map<order_book::core::OrderId, std::vector<InternalOrderId>> children_by_parent_;
    std::unordered_map<std::string, IdentityTombstone> tombstones_;
};

} // namespace lob::order_lifecycle::identity
