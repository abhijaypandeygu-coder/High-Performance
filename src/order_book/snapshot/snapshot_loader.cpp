#include "order_book/snapshot/snapshot_loader.hpp"

#include <fstream>
#include <nlohmann/json.hpp>
#include <sstream>

#include "order_book/snapshot/snapshot_serializer.hpp"

namespace lob::order_book::snapshot {

namespace {

bool parse_levels(
    const nlohmann::json& arr,
    sides::BookSide side,
    std::vector<SnapshotPriceLevelRecord>& out,
    std::string& err) {
    if (!arr.is_array()) {
        err = "bids/asks must be arrays";
        return false;
    }
    out.reserve(arr.size());
    for (const auto& jl : arr) {
        if (!jl.is_object() ||
            !jl.contains("price_ticks") || !jl["price_ticks"].is_number_integer() ||
            !jl.contains("aggregate_quantity") || !jl["aggregate_quantity"].is_number_unsigned() ||
            !jl.contains("order_count") || !jl["order_count"].is_number_unsigned() ||
            !jl.contains("orders") || !jl["orders"].is_array()) {
            err = "Malformed price level object";
            return false;
        }
        SnapshotPriceLevelRecord lvl;
        lvl.price = jl["price_ticks"].get<core::PriceTick>();
        lvl.side = side;
        lvl.aggregate_quantity = jl["aggregate_quantity"].get<core::Quantity>();
        lvl.order_count = jl["order_count"].get<core::OrderCount>();

        for (const auto& jo : jl["orders"]) {
            if (!jo.is_object() ||
                !jo.contains("order_id") || !jo["order_id"].is_number_unsigned() ||
                !jo.contains("original_quantity") || !jo["original_quantity"].is_number_unsigned() ||
                !jo.contains("remaining_quantity") || !jo["remaining_quantity"].is_number_unsigned() ||
                !jo.contains("priority_primary") || !jo["priority_primary"].is_number_unsigned() ||
                !jo.contains("priority_secondary") || !jo["priority_secondary"].is_number_unsigned()) {
                err = "Malformed order object";
                return false;
            }
            SnapshotOrderRecord ord;
            ord.order_id = jo["order_id"].get<core::OrderId>();
            ord.side = side;
            ord.price = lvl.price;
            ord.original_quantity = jo["original_quantity"].get<core::Quantity>();
            ord.remaining_quantity = jo["remaining_quantity"].get<core::Quantity>();
            ord.priority.primary_sequence = jo["priority_primary"].get<std::uint64_t>();
            ord.priority.secondary_sequence = jo["priority_secondary"].get<std::uint64_t>();
            lvl.orders.push_back(ord);
        }
        out.push_back(std::move(lvl));
    }
    return true;
}

} // namespace

LoadSnapshotResult SnapshotLoader::load(const std::filesystem::path& path) const {
    if (!std::filesystem::exists(path)) {
        return {SnapshotOpError::FileNotFound, {}, "Snapshot file not found: " + path.string()};
    }
    std::ifstream in(path, std::ios::binary);
    if (!in.is_open()) {
        return {SnapshotOpError::FileNotFound, {}, "Unable to open snapshot file"};
    }
    std::ostringstream ss;
    ss << in.rdbuf();
    const std::string content = ss.str();
    if (content.empty()) {
        return {SnapshotOpError::InvalidJson, {}, "Snapshot file is empty"};
    }
    return parse_json_string(content);
}

LoadSnapshotResult SnapshotLoader::parse_json_string(const std::string& json_text) const {
    nlohmann::json j;
    try {
        j = nlohmann::json::parse(json_text);
    } catch (const std::exception& e) {
        return {SnapshotOpError::InvalidJson, {}, std::string("JSON parse error: ") + e.what()};
    }

    if (!j.is_object()) {
        return {SnapshotOpError::InvalidJson, {}, "Root JSON must be an object"};
    }

    const char* required_keys[] = {
        "format", "schema_version", "book_impl_version", "snapshot_id",
        "instrument_id", "book_state_version", "metadata", "bids", "asks", "integrity"
    };
    for (const char* k : required_keys) {
        if (!j.contains(k)) {
            return {SnapshotOpError::MissingField, {}, std::string("Missing required field: ") + k};
        }
    }

    if (!j["schema_version"].is_number_unsigned() || !j["book_impl_version"].is_number_unsigned() ||
        !j["book_state_version"].is_number_unsigned() || !j["snapshot_id"].is_string() ||
        !j["instrument_id"].is_string() || !j["format"].is_string()) {
        return {SnapshotOpError::InvalidFieldType, {}, "Invalid header field type"};
    }

    const auto schema_ver = j["schema_version"].get<std::uint32_t>();
    if (schema_ver != kSnapshotSchemaVersion) {
        return {SnapshotOpError::UnsupportedSchemaVersion, {}, "Unsupported snapshot schema version"};
    }
    const auto impl_ver = j["book_impl_version"].get<std::uint32_t>();
    if (impl_ver != kBookImplVersion) {
        return {SnapshotOpError::UnsupportedBookVersion, {}, "Unsupported book implementation version"};
    }

    BookSnapshot snap;
    snap.format = j["format"].get<std::string>();
    snap.schema_version = schema_ver;
    snap.book_impl_version = impl_ver;
    snap.snapshot_id = j["snapshot_id"].get<std::string>();
    snap.instrument_id = j["instrument_id"].get<std::string>();
    snap.book_state_version = j["book_state_version"].get<std::uint64_t>();

    const auto& meta = j["metadata"];
    if (!meta.is_object()) {
        return {SnapshotOpError::InvalidFieldType, {}, "metadata must be an object"};
    }
    if (meta.contains("created_at_utc_ns") && meta["created_at_utc_ns"].is_number_integer()) {
        snap.created_at_utc_ns = meta["created_at_utc_ns"].get<std::int64_t>();
    }
    if (meta.contains("snapshot_status") && meta["snapshot_status"].is_string()) {
        snap.snapshot_status = meta["snapshot_status"].get<std::string>();
    }
    if (meta.contains("dataset_id") && meta["dataset_id"].is_string()) {
        snap.dataset_id = meta["dataset_id"].get<std::string>();
    }
    if (meta.contains("replay_run_id") && meta["replay_run_id"].is_string()) {
        snap.replay_run_id = meta["replay_run_id"].get<std::string>();
    }

    std::string err;
    if (!parse_levels(j["bids"], sides::BookSide::Bid, snap.bids, err)) {
        return {SnapshotOpError::InvalidFieldType, {}, err};
    }
    if (!parse_levels(j["asks"], sides::BookSide::Ask, snap.asks, err)) {
        return {SnapshotOpError::InvalidFieldType, {}, err};
    }

    const auto& integ = j["integrity"];
    if (!integ.is_object() || !integ.contains("checksum") || !integ["checksum"].is_string()) {
        return {SnapshotOpError::MissingField, {}, "Missing integrity.checksum"};
    }
    snap.checksum = integ["checksum"].get<std::string>();
    if (integ.contains("algorithm") && integ["algorithm"].is_string()) {
        snap.checksum_algorithm = integ["algorithm"].get<std::string>();
    }

    const std::string expected_checksum = SnapshotSerializer::compute_checksum(snap);
    if (snap.checksum != expected_checksum) {
        return {SnapshotOpError::ChecksumMismatch, {}, "Snapshot SHA-256 checksum mismatch"};
    }

    return {SnapshotOpError::None, std::move(snap), {}};
}

} // namespace lob::order_book::snapshot
