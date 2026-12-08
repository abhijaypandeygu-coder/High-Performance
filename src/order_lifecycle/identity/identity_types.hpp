#pragma once

#include <compare>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "order_book/core/quantity.hpp"

namespace lob::order_lifecycle::identity {

inline constexpr std::uint32_t kIdentitySchemaVersion = 1;

struct InternalOrderId {
    order_book::core::OrderId value{0};

    constexpr bool valid() const noexcept { return value != 0; }
    constexpr auto operator<=>(const InternalOrderId&) const noexcept = default;
};

enum class ClientNamespaceScope : std::uint8_t {
    PerClient = 0,
    PerAccount = 1,
    PerStrategy = 2,
    PerSession = 3,
    Global = 4
};

enum class MissingClientIdPolicy : std::uint8_t {
    Reject = 0,
    GenerateGatewayId = 1,
    Optional = 2
};

enum class ClientIdReusePolicy : std::uint8_t {
    NeverReuse = 0,
    ReuseAfterTerminalState = 1,
    ReuseAfterRetentionPeriod = 2
};

enum class VenueIdStatus : std::uint8_t {
    NotAssigned = 0,
    PendingAssignment = 1,
    Assigned = 2,
    Invalidated = 3,
    Unknown = 4
};

enum class IdentityErrorCode : std::uint8_t {
    None = 0,
    EmptyClientOrderId,
    InvalidClientOrderId,
    DuplicateClientOrderId,
    InternalOrderIdExhausted,
    DuplicateInternalOrderId,
    DuplicateVenueOrderId,
    ConflictingIdMapping,
    UnknownInternalOrderId,
    UnknownExternalOrderId,
    InvalidVenueNamespace,
    InvalidSessionContext,
    IdentifierReuseNotAllowed,
    StaleIdMapping,
    IdentityPersistenceFailure,
    IdentityRecoveryFailure
};

struct ClientOrderId {
    std::string client_id;
    std::string account_id;
    std::string strategy_id;
    std::string session_id;
    std::string value;
};

struct VenueOrderId {
    std::string venue_id;
    std::string session_id;
    std::string value;
    VenueIdStatus status{VenueIdStatus::NotAssigned};
    std::int64_t assigned_at_ns{0};
};

struct OrderIdentityRecord {
    InternalOrderId internal_id{};
    ClientOrderId client_order_id;
    std::optional<VenueOrderId> venue_order_id;
    std::optional<InternalOrderId> parent_internal_id;
    std::optional<InternalOrderId> original_internal_id;
    std::uint32_t generation{1};
    bool terminal{false};
    std::int64_t terminal_timestamp_ns{0};
    std::int64_t created_at_ns{0};
};

struct OrderIdMapping {
    std::uint64_t mapping_id{0};
    InternalOrderId internal_id{};
    std::string namespace_name;
    std::string external_id;
    std::string external_system;
    std::string session_id;
    bool active{true};
    std::uint32_t version{1};
    std::int64_t created_at_ns{0};
};

struct IdentityTombstone {
    std::string scoped_client_key;
    InternalOrderId internal_id{};
    std::int64_t terminal_timestamp_ns{0};
    std::int64_t reuse_eligible_after_ns{0};
};

struct OrderIdentityConfig {
    ClientNamespaceScope client_scope{ClientNamespaceScope::PerAccount};
    MissingClientIdPolicy missing_client_id_policy{MissingClientIdPolicy::Reject};
    ClientIdReusePolicy reuse_policy{ClientIdReusePolicy::NeverReuse};
    std::int64_t retention_period_ns{0};
    std::size_t min_client_id_len{1};
    std::size_t max_client_id_len{64};
};

struct OrderIdentityResult {
    bool ok{false};
    IdentityErrorCode error{IdentityErrorCode::None};
    std::optional<InternalOrderId> internal_id;
    std::uint64_t mapping_id{0};
    bool duplicate_exact{false};
    std::string message;
};

} // namespace lob::order_lifecycle::identity
