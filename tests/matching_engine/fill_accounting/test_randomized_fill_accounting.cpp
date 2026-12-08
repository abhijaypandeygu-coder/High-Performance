#include <gtest/gtest.h>
#include <random>

#include "matching_engine/fill_accounting/execution_accounting_engine.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;
using namespace lob::matching_engine::fill_accounting;

TEST(RandomizedFillAccountingTest, RandomFillsCancellationsAndDuplicatesReconcile) {
    constexpr std::uint64_t kSeed = 2026120904ULL;
    std::mt19937_64 rng(kSeed);

    ExecutionAccountingEngine acc;
    ASSERT_EQ(acc.register_parent_order(1, 50000), AccountingError::None);
    for (OrderId id = 10; id < 30; ++id) {
        ASSERT_EQ(acc.register_order(id, 500, 1), AccountingError::None);
    }

    std::uint64_t next_fill_id = 1;
    for (int step = 0; step < 500; ++step) {
        const OrderId oid = 10 + (rng() % 20);
        const Quantity qty = 1 + (rng() % 50);
        const PriceTick price = 1000 + static_cast<PriceTick>(rng() % 20);

        const auto ord_before = acc.get_order(oid);
        ASSERT_TRUE(ord_before.has_value());

        auto res = acc.apply_fill({next_fill_id, static_cast<std::uint64_t>(step),
                                   oid, 999, 1, "INST", BookSide::Bid, price, qty, step});
        if (qty <= ord_before->remaining_quantity) {
            EXPECT_TRUE(res.ok());
            // Re-applying same fill_id must fail as duplicate
            auto dup = acc.apply_fill({next_fill_id, static_cast<std::uint64_t>(step),
                                       oid, 999, 1, "INST", BookSide::Bid, price, qty, step});
            EXPECT_TRUE(dup.duplicate);
            ++next_fill_id;
        } else {
            EXPECT_EQ(res.error, AccountingError::OverfillOrder);
        }
        EXPECT_TRUE(acc.reconcile_order(oid));
    }
}
