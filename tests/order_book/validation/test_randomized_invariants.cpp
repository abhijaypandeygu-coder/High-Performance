#include <gtest/gtest.h>
#include <random>
#include <vector>

#include "order_book/levels/price_level_manager.hpp"
#include "order_book/queues/order_queue_manager.hpp"
#include "order_book/snapshot/snapshot_manager.hpp"
#include "order_book/validation/book_invariant_validator.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;
using namespace lob::order_book::levels;
using namespace lob::order_book::queues;
using namespace lob::order_book::snapshot;
using namespace lob::order_book::validation;

TEST(RandomizedInvariantsTest, MutationsAndSnapshotRestorePreserveAllInvariants) {
    constexpr std::uint64_t kSeed = 2026120806ULL;
    std::mt19937_64 rng(kSeed);
    std::uniform_int_distribution<PriceTick> bid_p(10000, 10010);
    std::uniform_int_distribution<PriceTick> ask_p(10011, 10020);
    std::uniform_int_distribution<Quantity> qty_dist(1, 50);
    std::uniform_int_distribution<int> op_dist(0, 2);

    BidSide bids;
    AskSide asks;
    PriceLevelManager lvl_mgr(bids, asks);
    OrderQueueManager q_mgr(lvl_mgr);
    BookStateVersionManager ver_mgr;
    BookInvariantValidator validator;

    std::vector<OrderHandle> handles;
    OrderId next_id = 1;

    for (int step = 0; step < 500; ++step) {
        if (handles.empty() || op_dist(rng) == 0) {
            const bool is_bid = (rng() % 2) == 0;
            const Quantity q = qty_dist(rng);
            const OrderId id = next_id++;
            auto res = q_mgr.insert_order({id, is_bid ? bid_p(rng) : ask_p(rng), q, q,
                                           is_bid ? BookSide::Bid : BookSide::Ask, {id, 0}});
            ASSERT_TRUE(res.ok());
            ver_mgr.commit_mutation();
            handles.push_back(res.handle);
        } else if (op_dist(rng) == 1) {
            const std::size_t idx = rng() % handles.size();
            auto view = q_mgr.find_order(handles[idx]);
            ASSERT_TRUE(view.has_value());
            if (view->remaining_quantity > 1) {
                ASSERT_TRUE(q_mgr.apply_fill(handles[idx], view->remaining_quantity / 2).ok());
                ver_mgr.commit_mutation();
            }
        } else {
            const std::size_t idx = rng() % handles.size();
            ASSERT_TRUE(q_mgr.remove_order(handles[idx]).ok());
            ver_mgr.commit_mutation();
            handles.erase(handles.begin() + static_cast<std::ptrdiff_t>(idx));
        }

        if (step % 25 == 0) {
            auto val = validator.validate_full(bids, asks, q_mgr, ver_mgr.current_version(), "INST");
            ASSERT_TRUE(val.valid) << "Failed at step " << step;
        }
    }

    // Snapshot round-trip + post-restore invariant check
    SnapshotManager snap_mgr;
    auto snap = snap_mgr.capture(bids, asks, ver_mgr, {"inv_snap", "INST", std::nullopt, "", ""});
    const std::string json = SnapshotSerializer::to_canonical_json(snap);
    SnapshotLoader loader;
    auto loaded = loader.parse_json_string(json);
    ASSERT_TRUE(loaded.ok());

    BidSide rbids;
    AskSide rasks;
    PriceLevelManager rlvl(rbids, rasks);
    OrderQueueManager rq(rlvl);
    BookStateVersionManager rver;
    BookRestorer restorer;
    ASSERT_TRUE(restorer.restore(loaded.snapshot, "INST", rbids, rasks, rq, rver).ok());

    auto post_restore = validator.validate_full(rbids, rasks, rq, rver.current_version(), "INST");
    EXPECT_TRUE(post_restore.valid);
    EXPECT_EQ(post_restore.checks_failed, 0u);
}
