#include <gtest/gtest.h>
#include <deque>
#include <map>
#include <random>
#include <vector>

#include "order_book/queues/order_queue_manager.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;
using namespace lob::order_book::levels;
using namespace lob::order_book::queues;

TEST(OrderQueuePropertiesTest, RandomizedFifoMatchesReferenceModel) {
    constexpr std::uint64_t kSeed = 2026120503ULL;
    std::mt19937_64 rng(kSeed);
    std::uniform_int_distribution<PriceTick> price_dist(10000, 10005);
    std::uniform_int_distribution<Quantity> qty_dist(1, 50);
    std::uniform_int_distribution<int> op_dist(0, 2);

    BidSide bids;
    AskSide asks;
    PriceLevelManager level_mgr(bids, asks);
    OrderQueueManager q_mgr(level_mgr);

    struct RefEntry { OrderHandle handle; Quantity qty; };
    std::map<PriceTick, std::deque<RefEntry>> ref_queues;
    std::vector<OrderHandle> active_handles;
    OrderId next_id = 1;

    for (int step = 0; step < 2000; ++step) {
        if (active_handles.empty() || op_dist(rng) == 0) {
            const PriceTick p = price_dist(rng);
            const Quantity q = qty_dist(rng);
            const OrderId id = next_id++;
            auto res = q_mgr.insert_order({id, p, q, q, BookSide::Bid, {id, 0}});
            ASSERT_TRUE(res.ok());
            ref_queues[p].push_back({res.handle, q});
            active_handles.push_back(res.handle);
        } else if (op_dist(rng) == 1) {
            // Partial fill of front of some non-empty queue
            const std::size_t idx = rng() % active_handles.size();
            const OrderHandle h = active_handles[idx];
            auto view = q_mgr.find_order(h);
            ASSERT_TRUE(view.has_value());
            if (view->remaining_quantity > 1) {
                const Quantity fill = view->remaining_quantity / 2;
                ASSERT_TRUE(q_mgr.apply_fill(h, fill).ok());
                for (auto& entry : ref_queues[view->price]) {
                    if (entry.handle == h) {
                        entry.qty -= fill;
                        break;
                    }
                }
            }
        } else {
            // Remove random active order
            const std::size_t idx = rng() % active_handles.size();
            const OrderHandle h = active_handles[idx];
            auto view = q_mgr.find_order(h);
            ASSERT_TRUE(view.has_value());
            const PriceTick p = view->price;
            ASSERT_TRUE(q_mgr.remove_order(h).ok());

            auto& dq = ref_queues[p];
            for (auto it = dq.begin(); it != dq.end(); ++it) {
                if (it->handle == h) {
                    dq.erase(it);
                    break;
                }
            }
            if (dq.empty()) {
                ref_queues.erase(p);
            }
            active_handles.erase(active_handles.begin() + static_cast<std::ptrdiff_t>(idx));
        }
    }

    EXPECT_EQ(q_mgr.active_order_count(), active_handles.size());
    EXPECT_EQ(bids.level_count(), ref_queues.size());

    for (const auto& [p, dq] : ref_queues) {
        auto val = level_mgr.validate_level(BookSide::Bid, p);
        EXPECT_TRUE(val.valid);
        EXPECT_EQ(val.stored_order_count, dq.size());
        EXPECT_EQ(q_mgr.level_head(BookSide::Bid, p)->order_id, dq.front().handle.order_id);
        EXPECT_EQ(q_mgr.level_tail(BookSide::Bid, p)->order_id, dq.back().handle.order_id);
        for (std::size_t i = 0; i < dq.size(); ++i) {
            EXPECT_EQ(q_mgr.queue_position(dq[i].handle), i + 1);
        }
    }
}
