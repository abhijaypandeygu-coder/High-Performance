#include <gtest/gtest.h>

#include <cmath>
#include <set>

#include "ingestion/sources/synthetic/synthetic_source.hpp"

namespace {

using namespace lob::ingestion::sources;

TEST(SyntheticSourceTest, DeterministicSeedReproducibilityAndEventCount) {
    SourceConfig cfg;
    cfg.source_id = "synth_det";
    cfg.type = SourceType::Synthetic;
    cfg.synthetic.seed = 987654321ULL;
    cfg.synthetic.event_count = 500;
    cfg.synthetic.instrument = "AAPL";
    cfg.synthetic.tick_size = 0.01;
    cfg.synthetic.lot_size = 5;

    SyntheticSource s1;
    SyntheticSource s2;
    ASSERT_TRUE(s1.initialize(cfg).ok());
    ASSERT_TRUE(s2.initialize(cfg).ok());

    std::vector<RawMarketRecord> r1;
    std::vector<RawMarketRecord> r2;

    while (s1.has_more()) {
        auto b = s1.read_batch(120);
        ASSERT_TRUE(b.ok());
        r1.insert(r1.end(), b.value().records.begin(), b.value().records.end());
    }
    while (s2.has_more()) {
        auto b = s2.read_batch(120);
        ASSERT_TRUE(b.ok());
        r2.insert(r2.end(), b.value().records.begin(), b.value().records.end());
    }

    ASSERT_EQ(r1.size(), 500u);
    ASSERT_EQ(r2.size(), 500u);
    for (std::size_t i = 0; i < r1.size(); ++i) {
        EXPECT_EQ(r1[i].raw_event_type, r2[i].raw_event_type);
        EXPECT_EQ(r1[i].raw_side, r2[i].raw_side);
        EXPECT_EQ(r1[i].raw_price, r2[i].raw_price);
        EXPECT_EQ(r1[i].raw_quantity, r2[i].raw_quantity);
        EXPECT_EQ(r1[i].source_timestamp, r2[i].source_timestamp);
        EXPECT_EQ(r1[i].source_sequence, r2[i].source_sequence);
    }
}

TEST(SyntheticSourceTest, EnforcesTickAndLotConstraintsAndCoversEventTypes) {
    SourceConfig cfg;
    cfg.source_id = "synth_constraints";
    cfg.type = SourceType::Synthetic;
    cfg.synthetic.seed = 42;
    cfg.synthetic.event_count = 1000;
    cfg.synthetic.tick_size = 0.05;
    cfg.synthetic.lot_size = 10;
    cfg.synthetic.scenario = "normal";

    SyntheticSource src;
    ASSERT_TRUE(src.initialize(cfg).ok());
    auto b = src.read_batch(1000);
    ASSERT_TRUE(b.ok());
    ASSERT_EQ(b.value().records.size(), 1000u);

    std::set<std::string> event_types;
    for (const auto& rec : b.value().records) {
        event_types.insert(rec.raw_event_type);
        const double px = std::stod(rec.raw_price);
        const double ticks = px / 0.05;
        EXPECT_NEAR(ticks, std::round(ticks), 1e-4);

        const long long qty = std::stoll(rec.raw_quantity);
        EXPECT_GT(qty, 0);
        EXPECT_EQ(qty % 10, 0);
    }

    EXPECT_TRUE(event_types.contains("SNAPSHOT"));
    EXPECT_TRUE(event_types.contains("ADD"));
    EXPECT_TRUE(event_types.contains("CANCEL"));
    EXPECT_TRUE(event_types.contains("MODIFY"));
    EXPECT_TRUE(event_types.contains("TRADE"));
    EXPECT_TRUE(event_types.contains("DEPTH_UPDATE"));
}

} // namespace
