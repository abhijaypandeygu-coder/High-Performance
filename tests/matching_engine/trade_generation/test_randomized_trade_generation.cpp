#include <gtest/gtest.h>
#include <random>
#include <unordered_set>

#include "matching_engine/trade_generation/trade_generator.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;
using namespace lob::matching_engine::fill_accounting;
using namespace lob::matching_engine::trade_generation;

TEST(RandomizedTradeGenerationTest, UniqueIdsOneToOneMappingAndConservation) {
    constexpr std::uint64_t kSeed = 2026120905ULL;
    std::mt19937_64 rng(kSeed);

    InMemoryTradeEventSink sink;
    TradeGenerator gen("RAND_RUN", &sink, true);
    std::unordered_set<std::string> trade_ids;
    Quantity total_qty = 0;

    for (std::uint64_t fid = 1; fid <= 500; ++fid) {
        const OrderId taker = 1 + (rng() % 50);
        const OrderId maker = 100 + (rng() % 50);
        const Quantity qty = 1 + (rng() % 100);
        const PriceTick px = 1000 + static_cast<PriceTick>(rng() % 50);
        const BookSide side = (rng() % 2 == 0) ? BookSide::Bid : BookSide::Ask;

        FillRecord f{fid, fid, taker, maker, std::nullopt, "INST", side, px, qty, static_cast<std::int64_t>(fid * 10)};
        auto res = gen.generate_trade(f);
        ASSERT_TRUE(res.accepted);
        EXPECT_TRUE(trade_ids.insert(res.trade_id).second);
        total_qty += qty;

        // Duplicate fill must not create another trade
        auto dup = gen.generate_trade(f);
        EXPECT_FALSE(dup.accepted);
        EXPECT_TRUE(dup.duplicate_detected);
    }

    EXPECT_EQ(gen.trade_count(), 500u);
    EXPECT_EQ(sink.events().size(), 500u);
    EXPECT_EQ(gen.audit_log().size(), 500u);

    Quantity audit_sum = 0;
    for (const auto& t : gen.all_trades()) {
        audit_sum += t.execution_quantity;
    }
    EXPECT_EQ(audit_sum, total_qty);
}
