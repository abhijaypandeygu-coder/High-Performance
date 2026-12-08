#include "order_book/snapshot/snapshot_serializer.hpp"

#include <fstream>
#include <nlohmann/json.hpp>

#include "ingestion/data_quality/sha256.hpp"

namespace lob::order_book::snapshot {

namespace {

nlohmann::json serialize_levels(const std::vector<SnapshotPriceLevelRecord>& levels) {
    nlohmann::json arr = nlohmann::json::array();
    for (const auto& lvl : levels) {
        nlohmann::json orders = nlohmann::json::array();
        for (const auto& ord : lvl.orders) {
            orders.push_back({
                {"order_id", ord.order_id},
                {"original_quantity", ord.original_quantity},
                {"remaining_quantity", ord.remaining_quantity},
                {"priority_primary", ord.priority.primary_sequence},
                {"priority_secondary", ord.priority.secondary_sequence}
            });
        }
        arr.push_back({
            {"price_ticks", lvl.price},
            {"aggregate_quantity", lvl.aggregate_quantity},
            {"order_count", lvl.order_count},
            {"orders", std::move(orders)}
        });
    }
    return arr;
}

nlohmann::json build_canonical_body(const BookSnapshot& snapshot) {
    nlohmann::json j;
    j["format"] = snapshot.format;
    j["schema_version"] = snapshot.schema_version;
    j["book_impl_version"] = snapshot.book_impl_version;
    j["snapshot_id"] = snapshot.snapshot_id;
    j["instrument_id"] = snapshot.instrument_id;
    j["book_state_version"] = snapshot.book_state_version;
    j["metadata"] = {
        {"created_at_utc_ns", snapshot.created_at_utc_ns.has_value() ? nlohmann::json(*snapshot.created_at_utc_ns) : nlohmann::json(nullptr)},
        {"price_representation", "integer_ticks"},
        {"quantity_representation", "integer_units"},
        {"snapshot_status", snapshot.snapshot_status},
        {"dataset_id", snapshot.dataset_id},
        {"replay_run_id", snapshot.replay_run_id}
    };
    j["bids"] = serialize_levels(snapshot.bids);
    j["asks"] = serialize_levels(snapshot.asks);
    return j;
}

} // namespace

std::string SnapshotSerializer::compute_checksum(const BookSnapshot& snapshot) {
    const std::string canonical_body = build_canonical_body(snapshot).dump();
    return ingestion::data_quality::Sha256::hash_string(canonical_body);
}

std::string SnapshotSerializer::to_canonical_json(const BookSnapshot& snapshot) {
    nlohmann::json j = build_canonical_body(snapshot);
    const std::string checksum = snapshot.checksum.empty()
        ? compute_checksum(snapshot)
        : snapshot.checksum;
    j["integrity"] = {
        {"algorithm", snapshot.checksum_algorithm},
        {"checksum", checksum}
    };
    return j.dump(2);
}

SnapshotOpResult SnapshotSerializer::save(
    BookSnapshot& snapshot,
    const std::filesystem::path& path,
    bool overwrite) const {
    if (!overwrite && std::filesystem::exists(path)) {
        return {SnapshotOpError::FileWriteFailed, snapshot.snapshot_id, snapshot.book_state_version,
                path.string(), "Snapshot file already exists"};
    }

    snapshot.checksum = compute_checksum(snapshot);
    const std::string payload = to_canonical_json(snapshot);

    std::error_code ec;
    if (path.has_parent_path()) {
        std::filesystem::create_directories(path.parent_path(), ec);
        if (ec) {
            return {SnapshotOpError::FileWriteFailed, snapshot.snapshot_id, snapshot.book_state_version,
                    path.string(), "Failed to create snapshot directory: " + ec.message()};
        }
    }

    auto tmp_path = path;
    tmp_path += ".tmp";
    {
        std::ofstream out(tmp_path, std::ios::binary | std::ios::trunc);
        if (!out.is_open()) {
            return {SnapshotOpError::FileWriteFailed, snapshot.snapshot_id, snapshot.book_state_version,
                    path.string(), "Failed to open temporary snapshot file"};
        }
        out.write(payload.data(), static_cast<std::streamsize>(payload.size()));
        out.flush();
        if (!out.good()) {
            return {SnapshotOpError::FileWriteFailed, snapshot.snapshot_id, snapshot.book_state_version,
                    path.string(), "Failed to write temporary snapshot file"};
        }
    }

    std::filesystem::rename(tmp_path, path, ec);
    if (ec) {
        std::filesystem::remove(tmp_path);
        return {SnapshotOpError::FileWriteFailed, snapshot.snapshot_id, snapshot.book_state_version,
                path.string(), "Failed to atomically rename snapshot file: " + ec.message()};
    }

    return {SnapshotOpError::None, snapshot.snapshot_id, snapshot.book_state_version,
            path.string(), {}};
}

} // namespace lob::order_book::snapshot
