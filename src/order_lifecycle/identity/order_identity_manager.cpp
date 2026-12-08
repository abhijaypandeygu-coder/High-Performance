#include "order_lifecycle/identity/order_identity_manager.hpp"

#include <cctype>
#include <fstream>
#include <limits>
#include <nlohmann/json.hpp>
#include <sstream>

namespace lob::order_lifecycle::identity {

OrderIdentityManager::OrderIdentityManager(OrderIdentityConfig config)
    : config_(std::move(config)) {}

bool OrderIdentityManager::is_valid_client_id_chars(const std::string& s) const noexcept {
    for (unsigned char c : s) {
        if (!(std::isalnum(c) || c == '_' || c == '-' || c == '.' || c == ':')) {
            return false;
        }
    }
    return true;
}

std::string OrderIdentityManager::build_scoped_client_key(const ClientOrderId& cid) const {
    switch (config_.client_scope) {
        case ClientNamespaceScope::PerClient:
            return cid.client_id + "|" + cid.value;
        case ClientNamespaceScope::PerAccount:
            return cid.account_id + "|" + cid.value;
        case ClientNamespaceScope::PerStrategy:
            return cid.strategy_id + "|" + cid.value;
        case ClientNamespaceScope::PerSession:
            return cid.session_id + "|" + cid.value;
        case ClientNamespaceScope::Global:
            return cid.value;
    }
    return cid.value;
}

std::string OrderIdentityManager::build_scoped_venue_key(
    const std::string& venue_id,
    const std::string& session_id,
    const std::string& value) const {
    return venue_id + "|" + session_id + "|" + value;
}

std::string OrderIdentityManager::build_external_key(
    const std::string& ns,
    const std::string& session_id,
    const std::string& ext_id) const {
    return ns + "|" + session_id + "|" + ext_id;
}

OrderIdentityResult OrderIdentityManager::register_order(
    ClientOrderId client_order_id,
    std::int64_t created_at_ns,
    std::optional<InternalOrderId> parent_internal_id,
    std::optional<InternalOrderId> original_internal_id) {
    if (exhausted_) {
        return {false, IdentityErrorCode::InternalOrderIdExhausted, std::nullopt, 0, false,
                "InternalOrderId counter exhausted"};
    }

    if (client_order_id.value.empty()) {
        if (config_.missing_client_id_policy == MissingClientIdPolicy::Reject) {
            return {false, IdentityErrorCode::EmptyClientOrderId, std::nullopt, 0, false,
                    "ClientOrderId is required"};
        }
        if (config_.missing_client_id_policy == MissingClientIdPolicy::GenerateGatewayId) {
            client_order_id.value = "GW_" + std::to_string(next_gateway_id_++);
        }
    }

    if (!client_order_id.value.empty()) {
        if (client_order_id.value.size() < config_.min_client_id_len ||
            client_order_id.value.size() > config_.max_client_id_len ||
            !is_valid_client_id_chars(client_order_id.value)) {
            return {false, IdentityErrorCode::InvalidClientOrderId, std::nullopt, 0, false,
                    "ClientOrderId failed length or character validation"};
        }

        const std::string scoped_key = build_scoped_client_key(client_order_id);
        if (client_index_.find(scoped_key) != client_index_.end()) {
            return {false, IdentityErrorCode::DuplicateClientOrderId, std::nullopt, 0, false,
                    "Duplicate active ClientOrderId in namespace"};
        }

        auto tomb_it = tombstones_.find(scoped_key);
        if (tomb_it != tombstones_.end()) {
            if (config_.reuse_policy == ClientIdReusePolicy::NeverReuse) {
                return {false, IdentityErrorCode::IdentifierReuseNotAllowed, std::nullopt, 0, false,
                        "ClientOrderId reuse is forbidden by policy"};
            }
            if (config_.reuse_policy == ClientIdReusePolicy::ReuseAfterRetentionPeriod &&
                created_at_ns < tomb_it->second.reuse_eligible_after_ns) {
                return {false, IdentityErrorCode::IdentifierReuseNotAllowed, std::nullopt, 0, false,
                        "ClientOrderId retention period has not elapsed"};
            }
        }
    }

    const InternalOrderId new_id{next_internal_id_};
    if (next_internal_id_ == std::numeric_limits<order_book::core::OrderId>::max()) {
        exhausted_ = true;
    } else {
        ++next_internal_id_;
    }

    std::uint32_t gen = 1;
    if (original_internal_id.has_value()) {
        auto orig_it = identities_.find(original_internal_id->value);
        if (orig_it != identities_.end()) {
            gen = orig_it->second.generation + 1;
        }
    }

    OrderIdentityRecord rec;
    rec.internal_id = new_id;
    rec.client_order_id = client_order_id;
    rec.parent_internal_id = parent_internal_id;
    rec.original_internal_id = original_internal_id;
    rec.generation = gen;
    rec.created_at_ns = created_at_ns;

    identities_.emplace(new_id.value, rec);
    if (!client_order_id.value.empty()) {
        const std::string scoped_key = build_scoped_client_key(client_order_id);
        client_index_[scoped_key] = new_id.value;
    }
    if (parent_internal_id.has_value()) {
        children_by_parent_[parent_internal_id->value].push_back(new_id);
    }

    return {true, IdentityErrorCode::None, new_id, 0, false, {}};
}

OrderIdentityResult OrderIdentityManager::register_replacement(
    InternalOrderId original_internal_id,
    ClientOrderId new_client_order_id,
    std::int64_t created_at_ns) {
    auto it = identities_.find(original_internal_id.value);
    if (it == identities_.end()) {
        return {false, IdentityErrorCode::UnknownInternalOrderId, std::nullopt, 0, false,
                "Original internal order ID not found"};
    }
    return register_order(std::move(new_client_order_id), created_at_ns,
                          it->second.parent_internal_id, original_internal_id);
}

OrderIdentityResult OrderIdentityManager::register_venue_id(
    InternalOrderId internal_id,
    VenueOrderId venue_order_id) {
    auto it = identities_.find(internal_id.value);
    if (it == identities_.end()) {
        return {false, IdentityErrorCode::UnknownInternalOrderId, std::nullopt, 0, false,
                "Internal order ID not found"};
    }
    if (venue_order_id.venue_id.empty() || venue_order_id.value.empty()) {
        return {false, IdentityErrorCode::InvalidVenueNamespace, std::nullopt, 0, false,
                "Venue ID and value must be non-empty"};
    }

    const std::string vkey = build_scoped_venue_key(
        venue_order_id.venue_id, venue_order_id.session_id, venue_order_id.value);
    auto vit = venue_index_.find(vkey);
    if (vit != venue_index_.end()) {
        if (vit->second == internal_id.value) {
            return {true, IdentityErrorCode::None, internal_id, 0, true,
                    "Exact duplicate venue acknowledgement"};
        }
        return {false, IdentityErrorCode::DuplicateVenueOrderId, std::nullopt, 0, false,
                "Venue order ID already mapped to a different internal order"};
    }

    venue_order_id.status = VenueIdStatus::Assigned;
    it->second.venue_order_id = venue_order_id;
    venue_index_.emplace(vkey, internal_id.value);

    const std::uint64_t mid = next_mapping_id_++;
    mappings_by_order_[internal_id.value].push_back(OrderIdMapping{
        mid, internal_id, "VENUE", venue_order_id.value,
        venue_order_id.venue_id, venue_order_id.session_id, true, 1, venue_order_id.assigned_at_ns
    });

    return {true, IdentityErrorCode::None, internal_id, mid, false, {}};
}

OrderIdentityResult OrderIdentityManager::register_external_mapping(
    InternalOrderId internal_id,
    const std::string& namespace_name,
    const std::string& external_id,
    const std::string& external_system,
    const std::string& session_id,
    std::int64_t timestamp_ns) {
    if (identities_.find(internal_id.value) == identities_.end()) {
        return {false, IdentityErrorCode::UnknownInternalOrderId, std::nullopt, 0, false,
                "Internal order ID not found"};
    }
    const std::string ekey = build_external_key(namespace_name, session_id, external_id);
    auto eit = external_index_.find(ekey);
    if (eit != external_index_.end()) {
        if (eit->second == internal_id.value) {
            return {true, IdentityErrorCode::None, internal_id, 0, true, "Idempotent mapping"};
        }
        return {false, IdentityErrorCode::ConflictingIdMapping, std::nullopt, 0, false,
                "External identifier already mapped to a different order"};
    }

    external_index_.emplace(ekey, internal_id.value);
    const std::uint64_t mid = next_mapping_id_++;
    mappings_by_order_[internal_id.value].push_back(OrderIdMapping{
        mid, internal_id, namespace_name, external_id, external_system, session_id, true, 1, timestamp_ns
    });
    return {true, IdentityErrorCode::None, internal_id, mid, false, {}};
}

OrderIdentityResult OrderIdentityManager::mark_terminal(
    InternalOrderId internal_id,
    std::int64_t terminal_timestamp_ns) {
    auto it = identities_.find(internal_id.value);
    if (it == identities_.end()) {
        return {false, IdentityErrorCode::UnknownInternalOrderId, std::nullopt, 0, false,
                "Internal order ID not found"};
    }
    it->second.terminal = true;
    it->second.terminal_timestamp_ns = terminal_timestamp_ns;

    if (!it->second.client_order_id.value.empty()) {
        const std::string scoped_key = build_scoped_client_key(it->second.client_order_id);
        tombstones_[scoped_key] = IdentityTombstone{
            scoped_key,
            internal_id,
            terminal_timestamp_ns,
            terminal_timestamp_ns + config_.retention_period_ns
        };
        if (config_.reuse_policy != ClientIdReusePolicy::NeverReuse) {
            client_index_.erase(scoped_key);
        }
    }
    return {true, IdentityErrorCode::None, internal_id, 0, false, {}};
}

std::optional<OrderIdentityRecord> OrderIdentityManager::find_by_internal_id(
    InternalOrderId id) const {
    auto it = identities_.find(id.value);
    return it == identities_.end() ? std::nullopt : std::optional<OrderIdentityRecord>{it->second};
}

std::optional<InternalOrderId> OrderIdentityManager::resolve_client_id(
    const ClientOrderId& cid) const {
    const std::string key = build_scoped_client_key(cid);
    auto it = client_index_.find(key);
    return it == client_index_.end() ? std::nullopt : std::optional<InternalOrderId>{InternalOrderId{it->second}};
}

std::optional<InternalOrderId> OrderIdentityManager::resolve_venue_id(
    const std::string& venue_id,
    const std::string& session_id,
    const std::string& venue_order_value) const {
    const std::string key = build_scoped_venue_key(venue_id, session_id, venue_order_value);
    auto it = venue_index_.find(key);
    return it == venue_index_.end() ? std::nullopt : std::optional<InternalOrderId>{InternalOrderId{it->second}};
}

std::optional<InternalOrderId> OrderIdentityManager::resolve_external_mapping(
    const std::string& namespace_name,
    const std::string& external_id,
    const std::string& session_id) const {
    const std::string key = build_external_key(namespace_name, session_id, external_id);
    auto it = external_index_.find(key);
    return it == external_index_.end() ? std::nullopt : std::optional<InternalOrderId>{InternalOrderId{it->second}};
}

std::vector<OrderIdMapping> OrderIdentityManager::mappings_for_order(InternalOrderId id) const {
    auto it = mappings_by_order_.find(id.value);
    return it == mappings_by_order_.end() ? std::vector<OrderIdMapping>{} : it->second;
}

std::vector<InternalOrderId> OrderIdentityManager::children_of(InternalOrderId parent_id) const {
    auto it = children_by_parent_.find(parent_id.value);
    return it == children_by_parent_.end() ? std::vector<InternalOrderId>{} : it->second;
}

OrderIdentityResult OrderIdentityManager::save_snapshot(const std::filesystem::path& path) const {
    nlohmann::json j;
    j["schema_version"] = kIdentitySchemaVersion;
    j["next_internal_id"] = next_internal_id_;
    j["next_gateway_id"] = next_gateway_id_;
    j["next_mapping_id"] = next_mapping_id_;

    nlohmann::json recs = nlohmann::json::array();
    for (const auto& [id, r] : identities_) {
        nlohmann::json jr{
            {"internal_id", id},
            {"client_id", r.client_order_id.client_id},
            {"account_id", r.client_order_id.account_id},
            {"strategy_id", r.client_order_id.strategy_id},
            {"session_id", r.client_order_id.session_id},
            {"client_order_id", r.client_order_id.value},
            {"generation", r.generation},
            {"terminal", r.terminal},
            {"terminal_timestamp_ns", r.terminal_timestamp_ns},
            {"created_at_ns", r.created_at_ns}
        };
        if (r.parent_internal_id.has_value()) jr["parent_internal_id"] = r.parent_internal_id->value;
        if (r.original_internal_id.has_value()) jr["original_internal_id"] = r.original_internal_id->value;
        recs.push_back(std::move(jr));
    }
    j["identities"] = std::move(recs);

    nlohmann::json tombs = nlohmann::json::array();
    for (const auto& [k, t] : tombstones_) {
        tombs.push_back({
            {"scoped_client_key", k},
            {"internal_id", t.internal_id.value},
            {"terminal_timestamp_ns", t.terminal_timestamp_ns},
            {"reuse_eligible_after_ns", t.reuse_eligible_after_ns}
        });
    }
    j["tombstones"] = std::move(tombs);

    std::error_code ec;
    if (path.has_parent_path()) {
        std::filesystem::create_directories(path.parent_path(), ec);
    }
    auto tmp = path;
    tmp += ".tmp";
    {
        std::ofstream out(tmp, std::ios::binary | std::ios::trunc);
        if (!out.is_open()) {
            return {false, IdentityErrorCode::IdentityPersistenceFailure, std::nullopt, 0, false,
                    "Failed to open temp snapshot file"};
        }
        const std::string s = j.dump(2);
        out.write(s.data(), static_cast<std::streamsize>(s.size()));
        out.flush();
    }
    std::filesystem::rename(tmp, path, ec);
    if (ec) {
        std::filesystem::remove(tmp);
        return {false, IdentityErrorCode::IdentityPersistenceFailure, std::nullopt, 0, false,
                "Failed to rename identity snapshot"};
    }
    return {true, IdentityErrorCode::None, std::nullopt, 0, false, {}};
}

OrderIdentityResult OrderIdentityManager::load_snapshot(const std::filesystem::path& path) {
    if (!std::filesystem::exists(path)) {
        return {false, IdentityErrorCode::IdentityRecoveryFailure, std::nullopt, 0, false,
                "Identity snapshot not found"};
    }
    std::ifstream in(path, std::ios::binary);
    std::ostringstream ss;
    ss << in.rdbuf();

    nlohmann::json j;
    try {
        j = nlohmann::json::parse(ss.str());
    } catch (...) {
        return {false, IdentityErrorCode::IdentityRecoveryFailure, std::nullopt, 0, false,
                "Corrupted identity snapshot JSON"};
    }

    if (!j.contains("schema_version") || j["schema_version"].get<std::uint32_t>() != kIdentitySchemaVersion) {
        return {false, IdentityErrorCode::IdentityRecoveryFailure, std::nullopt, 0, false,
                "Unsupported identity snapshot schema version"};
    }

    OrderIdentityManager tmp(config_);
    tmp.next_internal_id_ = j.value("next_internal_id", 1ULL);
    tmp.next_gateway_id_ = j.value("next_gateway_id", 1ULL);
    tmp.next_mapping_id_ = j.value("next_mapping_id", 1ULL);

    for (const auto& jr : j["identities"]) {
        OrderIdentityRecord r;
        r.internal_id = InternalOrderId{jr["internal_id"].get<order_book::core::OrderId>()};
        r.client_order_id.client_id = jr.value("client_id", "");
        r.client_order_id.account_id = jr.value("account_id", "");
        r.client_order_id.strategy_id = jr.value("strategy_id", "");
        r.client_order_id.session_id = jr.value("session_id", "");
        r.client_order_id.value = jr.value("client_order_id", "");
        r.generation = jr.value("generation", 1u);
        r.terminal = jr.value("terminal", false);
        r.terminal_timestamp_ns = jr.value("terminal_timestamp_ns", 0LL);
        r.created_at_ns = jr.value("created_at_ns", 0LL);
        if (jr.contains("parent_internal_id")) {
            r.parent_internal_id = InternalOrderId{jr["parent_internal_id"].get<order_book::core::OrderId>()};
            tmp.children_by_parent_[r.parent_internal_id->value].push_back(r.internal_id);
        }
        if (jr.contains("original_internal_id")) {
            r.original_internal_id = InternalOrderId{jr["original_internal_id"].get<order_book::core::OrderId>()};
        }
        tmp.identities_.emplace(r.internal_id.value, r);
        if (!r.client_order_id.value.empty() &&
            (!r.terminal || config_.reuse_policy == ClientIdReusePolicy::NeverReuse)) {
            tmp.client_index_[tmp.build_scoped_client_key(r.client_order_id)] = r.internal_id.value;
        }
    }

    for (const auto& jt : j["tombstones"]) {
        IdentityTombstone t{
            jt["scoped_client_key"].get<std::string>(),
            InternalOrderId{jt["internal_id"].get<order_book::core::OrderId>()},
            jt["terminal_timestamp_ns"].get<std::int64_t>(),
            jt["reuse_eligible_after_ns"].get<std::int64_t>()
        };
        tmp.tombstones_.emplace(t.scoped_client_key, std::move(t));
    }

    *this = std::move(tmp);
    return {true, IdentityErrorCode::None, std::nullopt, 0, false, {}};
}

} // namespace lob::order_lifecycle::identity
