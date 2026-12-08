#include <gtest/gtest.h>
#include <map>
#include <memory>
#include <random>
#include <vector>

#include "order_book/levels/price_level_manager.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;
using namespace lob::order_book::levels;
using namespace lob::order_book::queues;

namespace {

class MockOrderQueue : public IOrderQueue {
public:
    void add(OrderId id, Quantity qty) { orders_[id] = qty; }
    void remove(OrderId id) { orders_.erase(id); }
    void set_qty(OrderId id, Quantity qty) { orders_[id] = qty; }

    bool empty() const noexcept override { return orders_.empty(); }
    std::size_t size() const noexcept override { return orders_.size(); }
    Quantity recompute_aggregate_quantity() const noexcept override {
        Quantity total = 0;
        for (const auto& [_, q] : orders_) total += q;
        return total;
    }
    bool contains(OrderId id) const noexcept override { return orders_.find(id) != orders_.end(); }

private:
    std::map<OrderId, Quantity> orders_;
};

} // namespace

TEST(PriceLevelValidationTest, DetectsQueueAndAggregateMismatch) {
    BidSide bids;
    AskSide asks;
    PriceLevelManager mgr(bids, asks);

    auto q = std::make_shared<MockOrderQueue>();
    q->add(1, 50);
    q->add(2, 30);

    ASSERT_TRUE(mgr.create_level(BookSide::Bid, 10500, q).ok());
    ASSERT_TRUE(mgr.add_order_contribution(BookSide::Bid, 10500, 50).ok());
    ASSERT_TRUE(mgr.add_order_contribution(BookSide::Bid, 10500, 30).ok());

    auto ok_res = mgr.validate_level(BookSide::Bid, 10500);
    EXPECT_TRUE(ok_res.valid);
    EXPECT_EQ(ok_res.stored_quantity, 80u);
    EXPECT_EQ(ok_res.recomputed_quantity, 80u);
    EXPECT_EQ(ok_res.stored_order_count, 2u);
    EXPECT_EQ(ok_res.recomputed_order_count, 2u);

    // Mutate queue without updating manager -> mismatch detected
    q->set_qty(1, 40);
    auto bad_res = mgr.validate_level(BookSide::Bid, 10500);
    EXPECT_FALSE(bad_res.valid);
    EXPECT_EQ(bad_res.recomputed_quantity, 70u);
    ASSERT_FALSE(bad_res.issues.empty());
    EXPECT_EQ(bad_res.issues.front().error, PriceLevelError::AggregateMismatch);
}

TEST(PriceLevelPropertiesTest, RandomizedOrdersMatchReferenceModel) {
    constexpr std::uint64_t kSeed = 2026120502ULL;
    std::mt19937_64 rng(kSeed);
    std::uniform_int_distribution<PriceTick> price_dist(10000, 10020);
    std::uniform_int_distribution<Quantity> qty_dist(1, 100);
    std::uniform_int_distribution<int> op_dist(0, 2);

    BidSide bids;
    AskSide asks;
    PriceLevelManager mgr(bids, asks);

    struct RefOrder { PriceTick price; Quantity qty; };
    std::map<OrderId, RefOrder> ref_orders;
    OrderId next_id = 1;

    for (int step = 0; step < 3000; ++step) {
        if (ref_orders.empty() || op_dist(rng) == 0) {
            const PriceTick p = price_dist(rng);
            const Quantity q = qty_dist(rng);
            if (!mgr.find_level(BookSide::Bid, p).has_value()) {
                ASSERT_TRUE(mgr.create_level(BookSide::Bid, p).ok());
            }
            ASSERT_TRUE(mgr.add_order_contribution(BookSide::Bid, p, q).ok());
            ref_orders[next_id++] = {p, q};
        } else if (op_dist(rng) == 1) {
            auto it = ref_orders.begin();
            if (it->second.qty > 1) {
                const Quantity fill = it->second.qty / 2;
                ASSERT_TRUE(mgr.apply_partial_fill(BookSide::Bid, it->second.price, fill).ok());
                it->second.qty -= fill;
            }
        } else {
            auto it = ref_orders.begin();
            ASSERT_TRUE(mgr.remove_order_contribution(BookSide::Bid, it->second.price, it->second.qty, true).ok());
            ref_orders.erase(it);
        }
    }

    // Reconcile every level against reference
    std::map<PriceTick, std::pair<Quantity, OrderCount>> ref_levels;
    for (const auto& [_, ord] : ref_orders) {
        ref_levels[ord.price].first += ord.qty;
        ref_levels[ord.price].second += 1;
    }

    EXPECT_EQ(bids.level_count(), ref_levels.size());
    for (const auto& [p, stats] : ref_levels) {
        auto view = mgr.find_level(BookSide::Bid, p);
        ASSERT_TRUE(view.has_value());
        EXPECT_EQ(view->aggregate_quantity, stats.first);
        EXPECT_EQ(view->order_count, stats.second);
    }
}
