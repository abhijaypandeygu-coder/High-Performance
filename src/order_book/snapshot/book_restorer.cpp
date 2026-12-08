#include "order_book/snapshot/book_restorer.hpp"

#include "order_book/snapshot/snapshot_validator.hpp"

namespace lob::order_book::snapshot {

SnapshotOpResult BookRestorer::restore(
    const BookSnapshot& snapshot,
    const std::string& expected_instrument_id,
    sides::BidSide& target_bids,
    sides::AskSide& target_asks,
    queues::OrderQueueManager& target_queue_mgr,
    BookStateVersionManager& target_version_mgr) const {
    if (!expected_instrument_id.empty() && snapshot.instrument_id != expected_instrument_id) {
        return {SnapshotOpError::InstrumentMismatch, snapshot.snapshot_id,
                snapshot.book_state_version, {}, "Instrument ID mismatch during restoration"};
    }

    SnapshotValidator validator;
    const auto val = validator.validate(snapshot);
    if (!val.ok()) {
        return {SnapshotOpError::ValidationFailed, snapshot.snapshot_id,
                snapshot.book_state_version, {},
                val.issues.empty() ? "Snapshot validation failed" : val.issues.front().message};
    }

    // Build temporary book state; target remains untouched if anything fails.
    sides::BidSide tmp_bids;
    sides::AskSide tmp_asks;
    levels::PriceLevelManager tmp_lvl_mgr(tmp_bids, tmp_asks);
    queues::OrderQueueManager tmp_q_mgr(tmp_lvl_mgr, target_queue_mgr.policy());

    auto populate_side = [&](const std::vector<SnapshotPriceLevelRecord>& levels) -> bool {
        for (const auto& lvl : levels) {
            for (const auto& ord : lvl.orders) {
                const queues::RestingOrder r{
                    ord.order_id,
                    ord.price,
                    ord.original_quantity,
                    ord.remaining_quantity,
                    ord.side,
                    ord.priority
                };
                if (!tmp_q_mgr.insert_order(r).ok()) {
                    return false;
                }
            }
        }
        return true;
    };

    if (!populate_side(snapshot.bids) || !populate_side(snapshot.asks)) {
        return {SnapshotOpError::ValidationFailed, snapshot.snapshot_id,
                snapshot.book_state_version, {}, "Failed to rebuild temporary order queues"};
    }

    // Atomic commit via noexcept swaps
    target_bids.swap(tmp_bids);
    target_asks.swap(tmp_asks);
    target_queue_mgr.swap_index(tmp_q_mgr);
    target_version_mgr.restore_version(snapshot.book_state_version);

    return {SnapshotOpError::None, snapshot.snapshot_id, snapshot.book_state_version, {}, {}};
}

} // namespace lob::order_book::snapshot
