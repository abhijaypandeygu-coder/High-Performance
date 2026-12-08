#pragma once

#include <string>

#include "order_book/levels/price_level_manager.hpp"
#include "order_book/queues/order_queue_manager.hpp"
#include "order_book/sides/ask_side.hpp"
#include "order_book/sides/bid_side.hpp"
#include "order_book/snapshot/book_snapshot.hpp"
#include "order_book/snapshot/state_version_manager.hpp"

namespace lob::order_book::snapshot {

/// Atomically restores a validated BookSnapshot into target M03.01–M03.03 structures
/// by building a fresh temporary book and swapping only after all checks succeed.
class BookRestorer {
public:
    SnapshotOpResult restore(
        const BookSnapshot& snapshot,
        const std::string& expected_instrument_id,
        sides::BidSide& target_bids,
        sides::AskSide& target_asks,
        queues::OrderQueueManager& target_queue_mgr,
        BookStateVersionManager& target_version_mgr) const;
};

} // namespace lob::order_book::snapshot
