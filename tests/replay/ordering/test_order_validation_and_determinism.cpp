#include <gtest/gtest.h>

#include <cstdint>
#include <string>
#include <vector>

#include "ingestion/event_normalization/normalized_event.hpp"
#include "replay/ordering/deterministic_sequence_assigner.hpp"
#include "replay/ordering/event_order_validator.hpp"
#include "replay/ordering/event_tie_breaker.hpp"
#include "replay/ordering/ordering_config.hpp"
#include "replay/ordering/ordering_diagnostics.hpp"
#include "replay/ordering/ordering_policy.hpp"
#include "replay/ordering/source_priority_resolver.hpp"

namespace lob::replay::ordering {
namespace {

using lob::ingestion::event_normalization::NormalizedMarketEvent;

NormalizedMarketEvent make_event(
    const std::string& id,
    const std::string& source_id,
    const std::string& instrument_id,
    std::int64_t exchange_ts,
    std::uint64_t seq) {
    NormalizedMarketEvent ev;
    ev.event_id = id;
    ev.source.source_id = source_id;
    ev.instrument_id = instrument_id;
    ev.timestamps.exchange_timestamp.epoch_nanoseconds = exchange_ts;
    ev.sequence.sequence_number = seq;
    return ev;
}

TEST(EventOrderValidatorTest, DetectsPreOrderRegressionsDuplicatesAndConflicts) {
    OrderingConfiguration config;
    config.allow_negative_priorities = false;
    config.fail_on_cross_source_sequence_conflict = true;
    config.source_priorities = {{"SRC_A", 1}, {"SRC_B", -5}};

    SourcePriorityResolver resolver(config);
    OrderingDiagnosticsCollector diagnostics;
    EventOrderValidator validator;

    std::vector<NormalizedMarketEvent> events = {
        make_event("e1", "SRC_A", "AAPL", 1000, 10),
        make_event("e2", "SRC_A", "AAPL", 900, 10),  // timestamp regression + duplicate sequence
        make_event("e3", "SRC_A", "AAPL", 1100, 5),  // sequence regression
        make_event("e4", "SRC_B", "AAPL", 1200, 10), // negative priority + cross-source conflict
    };

    const bool ok = validator.validate_pre_order(events, config, resolver, diagnostics);
    EXPECT_FALSE(ok);

    const auto& counts = diagnostics.counts_by_code();
    EXPECT_GE(counts.at("INVALID_SOURCE_PRIORITY"), 1U);
    EXPECT_GE(counts.at("TIMESTAMP_REGRESSION"), 1U);
    EXPECT_GE(counts.at("DUPLICATE_SEQUENCE"), 1U);
    EXPECT_GE(counts.at("SEQUENCE_REGRESSION"), 1U);
    EXPECT_GE(counts.at("CROSS_SOURCE_SEQUENCE_CONFLICT"), 1U);
}

TEST(EventOrderValidatorTest, DetectsPostOrderMonotonicityDuplicateKeyAndUnresolvedTie) {
    OrderingConfiguration config;
    config.tie_breakers = {}; // Empty tie-breakers so ties remain unresolved
    EventTieBreaker tie_breaker(config);
    OrderingDiagnosticsCollector diagnostics;
    EventOrderValidator validator;

    auto e1 = make_event("e1", "SRC_A", "AAPL", 1000, 1);
    auto e2 = make_event("e2", "SRC_A", "AAPL", 1000, 1);
    auto e3 = make_event("e3", "SRC_A", "AAPL", 900, 2);

    std::vector<OrderingKeyEntry> entries;
    entries.push_back(OrderingKeyEntry{0, 1000, 1, 1, "SRC_A|AAPL", true, true, false, false, &e1});
    entries.push_back(OrderingKeyEntry{1, 1000, 1, 1, "SRC_A|AAPL", true, true, false, false, &e2});
    entries.push_back(OrderingKeyEntry{2, 900, 2, 1, "SRC_A|AAPL", true, true, false, false, &e3});

    const bool ok = validator.validate_post_order(entries, config, tie_breaker, diagnostics);
    EXPECT_FALSE(ok);

    const auto& counts = diagnostics.counts_by_code();
    EXPECT_GE(counts.at("DUPLICATE_ORDERING_KEY"), 1U);
    EXPECT_GE(counts.at("UNRESOLVED_TIE"), 1U);
    EXPECT_GE(counts.at("TIMESTAMP_REGRESSION"), 1U);
}

TEST(DeterministicSequenceAssignerTest, AssignsContiguousOrdinalsAndPreservesMetadata) {
    auto e0 = make_event("e0", "SRC_A", "AAPL", 2000, 42);
    auto e1 = make_event("e1", "SRC_A", "AAPL", 1000, 17);

    std::vector<OrderingKeyEntry> entries;
    entries.push_back(OrderingKeyEntry{1, 1000, 17, 1, "SRC_A|AAPL", true, true, false, false, &e1});
    entries.push_back(OrderingKeyEntry{0, 2000, 42, 1, "SRC_A|AAPL", true, true, false, false, &e0});

    DeterministicSequenceAssigner assigner(100);
    EXPECT_EQ(assigner.initial_ordinal(), 100U);

    std::vector<NormalizedMarketEvent> ordered_events;
    std::vector<OrderingDecision> decisions;
    assigner.assign(entries, ordered_events, decisions);

    ASSERT_EQ(ordered_events.size(), 2U);
    ASSERT_EQ(decisions.size(), 2U);

    EXPECT_EQ(decisions[0].output_ordinal, 100U);
    EXPECT_EQ(decisions[0].input_ordinal, 1U);
    EXPECT_EQ(decisions[0].sequence_number, 17U);
    EXPECT_EQ(ordered_events[0].sequence.sequence_number, 17U);

    EXPECT_EQ(decisions[1].output_ordinal, 101U);
    EXPECT_EQ(decisions[1].input_ordinal, 0U);
    EXPECT_EQ(decisions[1].sequence_number, 42U);
    EXPECT_EQ(ordered_events[1].sequence.sequence_number, 42U);
}

TEST(DeterministicSequenceAssignerTest, RepeatedExecutionIsIdentical) {
    auto e0 = make_event("e0", "SRC_A", "AAPL", 1000, 1);
    auto e1 = make_event("e1", "SRC_B", "MSFT", 1000, 2);
    std::vector<OrderingKeyEntry> entries = {
        OrderingKeyEntry{0, 1000, 1, 1, "SRC_A|AAPL", true, true, false, false, &e0},
        OrderingKeyEntry{1, 1000, 2, 2, "SRC_B|MSFT", true, true, false, false, &e1}
    };

    DeterministicSequenceAssigner assigner(0);
    std::vector<NormalizedMarketEvent> out1, out2;
    std::vector<OrderingDecision> dec1, dec2;

    assigner.assign(entries, out1, dec1);
    assigner.assign(entries, out2, dec2);

    ASSERT_EQ(dec1.size(), dec2.size());
    for (std::size_t i = 0; i < dec1.size(); ++i) {
        EXPECT_EQ(dec1[i].input_ordinal, dec2[i].input_ordinal);
        EXPECT_EQ(dec1[i].output_ordinal, dec2[i].output_ordinal);
        EXPECT_EQ(dec1[i].event_id, dec2[i].event_id);
        EXPECT_EQ(dec1[i].sequence_number, dec2[i].sequence_number);
    }
}

} // namespace
} // namespace lob::replay::ordering
