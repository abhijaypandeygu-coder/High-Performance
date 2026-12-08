#include "order_book/snapshot/snapshot_builder.hpp"

#include <memory>

namespace lob::order_book::snapshot {

namespace {

template <typename Side>
void capture_side(
    const Side& side,
    sides::BookSide book_side,
    std::vector<SnapshotPriceLevelRecord>& out) {
    out.reserve(side.level_count());
    for (const auto& [price, lvl] : side) {
        SnapshotPriceLevelRecord rec;
        rec.price = price;
        rec.side = book_side;
        rec.aggregate_quantity = lvl.aggregate_quantity;
        rec.order_count = lvl.order_count;
        if (lvl.queue) {
            auto q = std::static_pointer_cast<const queues::OrderQueue>(lvl.queue);
            rec.orders.reserve(q->size());
            for (const auto& ord : *q) {
                rec.orders.push_back(SnapshotOrderRecord{
                    ord.order_id,
                    ord.side,
                    ord.price,
                    ord.original_quantity,
                    ord.remaining_quantity,
                    ord.priority
                });
            }
        }
        out.push_back(std::move(rec));
    }
}

} // namespace

BookSnapshot BookSnapshotBuilder::capture(
    const sides::BidSide& bids,
    const sides::AskSide& asks,
    const BookStateVersionManager& version_mgr,
    const SnapshotCaptureMetadata& meta) const {
    BookSnapshot snap;
    snap.snapshot_id = meta.snapshot_id;
    snap.instrument_id = meta.instrument_id;
    snap.book_state_version = version_mgr.current_version();
    snap.created_at_utc_ns = meta.created_at_utc_ns;
    snap.dataset_id = meta.dataset_id;
    snap.replay_run_id = meta.replay_run_id;
    snap.snapshot_status = "complete";

    capture_side(bids, sides::BookSide::Bid, snap.bids);
    capture_side(asks, sides::BookSide::Ask, snap.asks);
    return snap;
}

} // namespace lob::order_book::snapshot
