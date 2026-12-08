#include <gtest/gtest.h>

#include <cstdint>
#include <filesystem>
#include <string>
#include <vector>

#include "ingestion/event_normalization/normalized_event.hpp"
#include "replay/ordering/ordering_config.hpp"
#include "replay/ordering/ordering_engine.hpp"
#include "replay/ordering/ordering_types.hpp"

namespace {

using lob::ingestion::event_normalization::NormalizedMarketEvent;
using lob::replay::ordering::MissingFieldPolicy;
using lob::replay::ordering::OrderingConfigLoader;
using lob::replay::ordering::OrderingConfiguration;
using lob::replay::ordering::OrderingEngine;
using lob::replay::ordering::OrderingMode;
using lob::replay::ordering::OrderingResult;
using lob::replay::ordering::SequenceScopeMode;
using lob::replay::ordering::TieBreakerType;
using lob::replay::ordering::TimestampField;
using lob::replay::ordering::UnknownSourcePolicy;

NormalizedMarketEvent make_market_event(
    const std::string& event_id,
    const std::string& source_id,
    const std::string& instrument_id,
    std::int64_t exchange_ts_ns,
    std::uint64_t sequence_number,
    std::uint64_t input_ordinal) {
    NormalizedMarketEvent ev;
    ev.event_id = event_id;
    ev.source.source_id = source_id;
    ev.source.feed_id = "feed_a";
    ev.source.source_record_index = input_ordinal;
    ev.instrument_id = instrument_id;
    ev.timestamps.exchange_timestamp.epoch_nanoseconds = exchange_ts_ns;
    ev.timestamps.exchange_timestamp.valid = true;
    ev.timestamps.receive_timestamp.epoch_nanoseconds = exchange_ts_ns + 500;
    ev.timestamps.receive_timestamp.valid = true;
    ev.timestamps.ingestion_timestamp.epoch_nanoseconds = exchange_ts_ns + 1000;
    ev.timestamps.ingestion_timestamp.valid = true;
    ev.sequence.sequence_number = sequence_number;
    ev.sequence.scope_id = source_id + "|" + instrument_id;
    (void)input_ordinal;
    return ev;
}

TEST(OrderingIntegrationTest, EndToEndSequenceFirstProducesM0202CompatibleResult) {
    OrderingConfiguration config;
    config.mode = OrderingMode::SequenceFirst;
    config.sequence_scope_mode = SequenceScopeMode::PerSourceInstrument;
    config.source_priorities = {{"itch", 1}, {"ouch", 2}};
    config.unknown_source_policy = UnknownSourcePolicy::Reject;

    OrderingEngine engine(config, 100);

    std::vector<NormalizedMarketEvent> input = {
        make_market_event("ev-3", "itch", "AAPL", 1'000'000'300, 3, 0),
        make_market_event("ev-1", "itch", "AAPL", 1'000'000'100, 1, 1),
        make_market_event("ev-2", "itch", "AAPL", 1'000'000'200, 2, 2),
        make_market_event("ev-4", "ouch", "MSFT", 1'000'000'050, 1, 3),
    };

    const OrderingResult result = engine.order(input);
    EXPECT_TRUE(result.ok);
    ASSERT_EQ(result.ordered_events.size(), 4u);
    EXPECT_TRUE(result.rejected_events.empty());
    EXPECT_TRUE(result.unresolved_events.empty());
    ASSERT_EQ(result.decisions.size(), 4u);

    for (std::size_t i = 0; i < result.decisions.size(); ++i) {
        EXPECT_EQ(result.decisions[i].output_ordinal, 100u + i);
        EXPECT_TRUE(result.decisions[i].accepted);
        EXPECT_FALSE(result.decisions[i].unresolved);
    }

    EXPECT_EQ(result.summary.total_input_events, 4u);
    EXPECT_EQ(result.summary.ordered_events, 4u);
    EXPECT_FALSE(result.summary.configuration_fingerprint.empty());
}

TEST(OrderingIntegrationTest, TimestampFirstWithMultiSourceTieBreakingAndRejectUnknown) {
    OrderingConfiguration config;
    config.mode = OrderingMode::TimestampFirst;
    config.primary_timestamp_field = TimestampField::Exchange;
    config.missing_timestamp_policy = MissingFieldPolicy::Fallback;
    config.unknown_source_policy = UnknownSourcePolicy::Reject;
    config.source_priorities = {{"primary_feed", 1}, {"backup_feed", 5}};
    config.tie_breakers = {
        TieBreakerType::SourcePriority,
        TieBreakerType::SourceId,
        TieBreakerType::SourceSequence,
        TieBreakerType::StableInputOrdinal
    };

    OrderingEngine engine(config);

    std::vector<NormalizedMarketEvent> input = {
        make_market_event("b-1", "backup_feed", "SPY", 2'000'000'000, 10, 0),
        make_market_event("p-1", "primary_feed", "SPY", 2'000'000'000, 10, 1),
        make_market_event("u-1", "unknown_feed", "SPY", 1'500'000'000, 1, 2),
    };

    const OrderingResult result = engine.order(input);
    EXPECT_TRUE(result.ok);
    ASSERT_EQ(result.ordered_events.size(), 2u);
    ASSERT_EQ(result.rejected_events.size(), 1u);
    EXPECT_EQ(result.rejected_events[0].event_id, "u-1");
    EXPECT_EQ(result.ordered_events[0].event_id, "p-1");
    EXPECT_EQ(result.ordered_events[1].event_id, "b-1");
}

TEST(OrderingIntegrationTest, CompositeModeDeterministicAcrossRepeatedRuns) {
    const std::string cfg_path = std::filesystem::exists("config/replay/ordering_config.json")
        ? "config/replay/ordering_config.json"
        : "../config/replay/ordering_config.json";
    auto cfg_res = OrderingConfigLoader::load_from_file(cfg_path);
    ASSERT_TRUE(cfg_res.ok()) << cfg_res.error().message;

    OrderingConfiguration config = cfg_res.value();
    config.mode = OrderingMode::Composite;
    config.unknown_source_policy = UnknownSourcePolicy::AssignDefaultPriority;

    OrderingEngine engine(config);

    std::vector<NormalizedMarketEvent> input;
    input.reserve(50);
    for (int i = 49; i >= 0; --i) {
        input.push_back(make_market_event(
            "ev-" + std::to_string(i),
            (i % 2 == 0) ? "itch" : "ouch",
            "NVDA",
            5'000'000'000LL + (i / 5) * 1000LL,
            static_cast<std::uint64_t>(i + 1),
            static_cast<std::uint64_t>(49 - i)));
    }

    const OrderingResult r1 = engine.order(input);
    const OrderingResult r2 = engine.order(input);

    EXPECT_TRUE(r1.ok);
    EXPECT_TRUE(r2.ok);
    ASSERT_EQ(r1.ordered_events.size(), 50u);
    ASSERT_EQ(r2.ordered_events.size(), 50u);
    for (std::size_t i = 0; i < 50; ++i) {
        EXPECT_EQ(r1.ordered_events[i].event_id, r2.ordered_events[i].event_id);
        EXPECT_EQ(r1.decisions[i].output_ordinal, r2.decisions[i].output_ordinal);
    }
}

} // namespace
