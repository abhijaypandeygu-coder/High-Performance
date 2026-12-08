#pragma once

#include <filesystem>
#include <string>

#include "order_book/snapshot/book_restorer.hpp"
#include "order_book/snapshot/snapshot_builder.hpp"
#include "order_book/snapshot/snapshot_loader.hpp"
#include "order_book/snapshot/snapshot_serializer.hpp"
#include "order_book/snapshot/snapshot_validator.hpp"

namespace lob::order_book::snapshot {

/// High-level facade coordinating capture, serialization, loading,
/// validation, and atomic book restoration.
class SnapshotManager {
public:
    BookSnapshot capture(
        const sides::BidSide& bids,
        const sides::AskSide& asks,
        BookStateVersionManager& version_mgr,
        const SnapshotCaptureMetadata& meta) const;

    SnapshotOpResult capture_and_save(
        const sides::BidSide& bids,
        const sides::AskSide& asks,
        BookStateVersionManager& version_mgr,
        const SnapshotCaptureMetadata& meta,
        const std::filesystem::path& path,
        bool overwrite = false) const;

    LoadSnapshotResult load(const std::filesystem::path& path) const;
    SnapshotValidationResult validate(const BookSnapshot& snapshot) const;

    SnapshotOpResult load_and_restore(
        const std::filesystem::path& path,
        const std::string& expected_instrument_id,
        sides::BidSide& target_bids,
        sides::AskSide& target_asks,
        queues::OrderQueueManager& target_queue_mgr,
        BookStateVersionManager& target_version_mgr) const;

private:
    BookSnapshotBuilder builder_;
    SnapshotSerializer serializer_;
    SnapshotLoader loader_;
    SnapshotValidator validator_;
    BookRestorer restorer_;
};

} // namespace lob::order_book::snapshot
