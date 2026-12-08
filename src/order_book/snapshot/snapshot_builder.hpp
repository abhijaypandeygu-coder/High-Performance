#pragma once

#include <string>

#include "order_book/queues/order_queue.hpp"
#include "order_book/sides/ask_side.hpp"
#include "order_book/sides/bid_side.hpp"
#include "order_book/snapshot/book_snapshot.hpp"
#include "order_book/snapshot/state_version_manager.hpp"

namespace lob::order_book::snapshot {

struct SnapshotCaptureMetadata {
    std::string snapshot_id;
    std::string instrument_id;
    std::optional<std::int64_t> created_at_utc_ns;
    std::string dataset_id;
    std::string replay_run_id;
};

/// Captures a complete, deterministic, immutable BookSnapshot from committed
/// M03.01–M03.03 book state without mutating the book or advancing state version.
class BookSnapshotBuilder {
public:
    BookSnapshot capture(
        const sides::BidSide& bids,
        const sides::AskSide& asks,
        const BookStateVersionManager& version_mgr,
        const SnapshotCaptureMetadata& meta) const;
};

} // namespace lob::order_book::snapshot
