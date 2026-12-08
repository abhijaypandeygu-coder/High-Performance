#include "order_book/snapshot/snapshot_manager.hpp"

namespace lob::order_book::snapshot {

BookSnapshot SnapshotManager::capture(
    const sides::BidSide& bids,
    const sides::AskSide& asks,
    BookStateVersionManager& version_mgr,
    const SnapshotCaptureMetadata& meta) const {
    auto snap = builder_.capture(bids, asks, version_mgr, meta);
    version_mgr.mark_snapshot_captured(snap.book_state_version);
    return snap;
}

SnapshotOpResult SnapshotManager::capture_and_save(
    const sides::BidSide& bids,
    const sides::AskSide& asks,
    BookStateVersionManager& version_mgr,
    const SnapshotCaptureMetadata& meta,
    const std::filesystem::path& path,
    bool overwrite) const {
    auto snap = builder_.capture(bids, asks, version_mgr, meta);
    auto res = serializer_.save(snap, path, overwrite);
    if (res.ok()) {
        version_mgr.mark_snapshot_captured(snap.book_state_version);
    }
    return res;
}

LoadSnapshotResult SnapshotManager::load(const std::filesystem::path& path) const {
    return loader_.load(path);
}

SnapshotValidationResult SnapshotManager::validate(const BookSnapshot& snapshot) const {
    return validator_.validate(snapshot);
}

SnapshotOpResult SnapshotManager::load_and_restore(
    const std::filesystem::path& path,
    const std::string& expected_instrument_id,
    sides::BidSide& target_bids,
    sides::AskSide& target_asks,
    queues::OrderQueueManager& target_queue_mgr,
    BookStateVersionManager& target_version_mgr) const {
    auto loaded = loader_.load(path);
    if (!loaded.ok()) {
        return {loaded.error, {}, 0, path.string(), loaded.message};
    }
    auto res = restorer_.restore(
        loaded.snapshot, expected_instrument_id,
        target_bids, target_asks, target_queue_mgr, target_version_mgr);
    res.file_path = path.string();
    return res;
}

} // namespace lob::order_book::snapshot
