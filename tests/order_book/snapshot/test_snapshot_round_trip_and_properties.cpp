#include <gtest/gtest.h>
#include <filesystem>
#include <random>
#include <vector>

#include "order_book/levels/price_level_manager.hpp"
#include "order_book/queries/order_book_queries.hpp"
#include "order_book/queues/order_queue_manager.hpp"
#include "order_book/snapshot/snapshot_manager.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;
using namespace lob::order_book::levels;
using namespace lob::order_book::queues;
using namespace lob::order_book::queries;
using namespace lob::order_book::snapshot;

TEST(SnapshotRoundTripTest, FullRoundTripEquivalenceAndAtomicFailureSafety) {
    BidSide src_bids;
    AskSide src_asks;
    PriceLevelManager src_lvl(src_bids, src_asks);
    OrderQueueManager src_q(src_lvl);
    BookStateVersionManager src_ver;
    SnapshotManager snap_mgr;

    ASSERT_TRUE(src_q.insert_order({1, 10500, 40, 40, BookSide::Bid, {1, 0}}).ok());
    src_ver.commit_mutation();
    auto h2 = src_q.insert_order({2, 10500, 60, 60, BookSide::Bid, {2, 0}}).handle;
    src_ver.commit_mutation();
    ASSERT_TRUE(src_q.apply_fill(h2, 15).ok());
    src_ver.commit_mutation();
    ASSERT_TRUE(src_q.insert_order({3, 10600, 80, 80, BookSide::Ask, {3, 0}}).ok());
    src_ver.commit_mutation();

    const auto tmp_dir = std::filesystem::temp_directory_path() / "lob_m0305_rt";
    std::filesystem::create_directories(tmp_dir);
    const auto path = tmp_dir / "roundtrip.json";

    ASSERT_TRUE(snap_mgr.capture_and_save(
        src_bids, src_asks, src_ver, {"rt_1", "AAPL", std::nullopt, "", ""}, path, true).ok());

    // Restore into fresh book
    BidSide dst_bids;
    AskSide dst_asks;
    PriceLevelManager dst_lvl(dst_bids, dst_asks);
    OrderQueueManager dst_q(dst_lvl);
    BookStateVersionManager dst_ver;

    // Instrument mismatch fails atomically without mutating dst
    ASSERT_TRUE(dst_q.insert_order({999, 9000, 10, 10, BookSide::Bid, {1, 0}}).ok());
    auto bad_restore = snap_mgr.load_and_restore(path, "MSFT", dst_bids, dst_asks, dst_q, dst_ver);
    EXPECT_FALSE(bad_restore.ok());
    EXPECT_EQ(bad_restore.error, SnapshotOpError::InstrumentMismatch);
    EXPECT_EQ(dst_bids.best_bid(), 9000);

    // Valid restore replaces dst completely
    auto ok_restore = snap_mgr.load_and_restore(path, "AAPL", dst_bids, dst_asks, dst_q, dst_ver);
    ASSERT_TRUE(ok_restore.ok());
    EXPECT_EQ(dst_ver.current_version(), src_ver.current_version());

    OrderBookQueries q_src(src_bids, src_asks);
    OrderBookQueries q_dst(dst_bids, dst_asks);
    EXPECT_EQ(q_dst.best_bid()->price, q_src.best_bid()->price);
    EXPECT_EQ(q_dst.best_bid()->aggregate_quantity, q_src.best_bid()->aggregate_quantity);
    EXPECT_EQ(q_dst.best_ask()->price, q_src.best_ask()->price);
    EXPECT_EQ(q_dst.spread().spread_ticks, q_src.spread().spread_ticks);
    EXPECT_EQ(q_dst.mid_price().mid, q_src.mid_price().mid);
    EXPECT_EQ(q_dst.total_visible_bid_quantity().value, q_src.total_visible_bid_quantity().value);
    EXPECT_EQ(q_dst.total_visible_ask_quantity().value, q_src.total_visible_ask_quantity().value);

    // Verify FIFO order preserved at 10500
    auto dst_queue = dst_q.get_queue(BookSide::Bid, 10500);
    ASSERT_NE(dst_queue, nullptr);
    EXPECT_EQ(dst_queue->head()->order_id, 1u);
    EXPECT_EQ(dst_queue->tail()->order_id, 2u);
    EXPECT_EQ(dst_queue->tail()->remaining_quantity, 45u);

    std::filesystem::remove_all(tmp_dir);
}

TEST(SnapshotPropertiesTest, RandomizedBookRoundTrip) {
    constexpr std::uint64_t kSeed = 2026120505ULL;
    std::mt19937_64 rng(kSeed);
    std::uniform_int_distribution<PriceTick> bid_p(10000, 10010);
    std::uniform_int_distribution<PriceTick> ask_p(10011, 10020);
    std::uniform_int_distribution<Quantity> qty_dist(1, 50);

    BidSide bids;
    AskSide asks;
    PriceLevelManager lvl_mgr(bids, asks);
    OrderQueueManager q_mgr(lvl_mgr);
    BookStateVersionManager ver_mgr;
    std::vector<OrderHandle> handles;
    OrderId next_id = 1;

    for (int i = 0; i < 500; ++i) {
        if (handles.empty() || (rng() % 3) != 0) {
            const bool is_bid = (rng() % 2) == 0;
            auto res = q_mgr.insert_order({
                next_id++, is_bid ? bid_p(rng) : ask_p(rng),
                qty_dist(rng), qty_dist(rng),
                is_bid ? BookSide::Bid : BookSide::Ask, {next_id, 0}
            });
            // Note: ensure original_quantity == remaining_quantity
            (void)res;
        }
    }
    // Rebuild cleanly with valid orders
    bids.clear();
    asks.clear();
    PriceLevelManager lvl2(bids, asks);
    OrderQueueManager q2(lvl2);
    for (int i = 0; i < 300; ++i) {
        const bool is_bid = (rng() % 2) == 0;
        const Quantity q = qty_dist(rng);
        auto res = q2.insert_order({next_id++, is_bid ? bid_p(rng) : ask_p(rng), q, q,
                                    is_bid ? BookSide::Bid : BookSide::Ask, {next_id, 0}});
        ASSERT_TRUE(res.ok());
        ver_mgr.commit_mutation();
        handles.push_back(res.handle);
    }

    SnapshotManager mgr;
    auto snap = mgr.capture(bids, asks, ver_mgr, {"rand_1", "INST", std::nullopt, "", ""});
    const std::string json_str = SnapshotSerializer::to_canonical_json(snap);
    SnapshotLoader loader;
    auto loaded = loader.parse_json_string(json_str);
    ASSERT_TRUE(loaded.ok());

    BidSide rbids;
    AskSide rasks;
    PriceLevelManager rlvl(rbids, rasks);
    OrderQueueManager rq(rlvl);
    BookStateVersionManager rver;
    BookRestorer restorer;
    ASSERT_TRUE(restorer.restore(loaded.snapshot, "INST", rbids, rasks, rq, rver).ok());

    OrderBookQueries q_orig(bids, asks);
    OrderBookQueries q_rest(rbids, rasks);
    EXPECT_EQ(q_rest.total_visible_bid_quantity().value, q_orig.total_visible_bid_quantity().value);
    EXPECT_EQ(q_rest.total_visible_ask_quantity().value, q_orig.total_visible_ask_quantity().value);
    EXPECT_EQ(rver.current_version(), ver_mgr.current_version());
}
