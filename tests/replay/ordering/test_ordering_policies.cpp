#include <algorithm>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "ingestion/event_normalization/normalized_event.hpp"
#include "replay/ordering/composite_ordering_policy.hpp"
#include "replay/ordering/event_tie_breaker.hpp"
#include "replay/ordering/ordering_config.hpp"
#include "replay/ordering/ordering_diagnostics.hpp"
#include "replay/ordering/sequence_ordering_policy.hpp"
#include "replay/ordering/source_priority_resolver.hpp"
#include "replay/ordering/timestamp_ordering_policy.hpp"

namespace {

using lob::ingestion::event_normalization::NormalizedMarketEvent;
using lob::replay::ordering::CompositeOrderingPolicy;
using lob::replay::ordering::EventTieBreaker;
using lob::replay::ordering::IEventOrderingPolicy;
using lob::replay::ordering::MissingFieldPolicy;
using lob::replay::ordering::OrderingConfiguration;
using lob::replay::ordering::OrderingDiagnosticsCollector;
using lob::replay::ordering::OrderingKeyEntry;
using lob::replay::ordering::OrderingMode;
using lob::replay::ordering::SequenceOrderingPolicy;
using lob::replay::ordering::SequenceScopeMode;
using lob::replay::ordering::SourcePriorityResolver;
using lob::replay::ordering::TieBreakerType;
using lob::replay::ordering::TimestampField;
using lob::replay::ordering::TimestampOrderingPolicy;

NormalizedMarketEvent make_event(
    const std::string& event_id,
    const std::string& source_id,
    const std::string& instrument_id,
    std::optional<std::uint64_t> seq,
    std::optional<std::int64_t> exchange_ns,
    std::optional<std::int64_t> receive_ns = std::nullopt,
    std::optional<std::int64_t> ingestion_ns = std::nullopt,
    const std::string& feed_id = "feed_a") {
    NormalizedMarketEvent ev;
    ev.event_id = event_id;
    ev.source.source_id = source_id;
    ev.source.feed_id = feed_id;
    ev.instrument_id = instrument_id;
    ev.sequence.sequence_number = seq;
    ev.timestamps.exchange_timestamp.epoch_nanoseconds = exchange_ns;
    ev.timestamps.receive_timestamp.epoch_nanoseconds = receive_ns;
    ev.timestamps.ingestion_timestamp.epoch_nanoseconds = ingestion_ns;
    return ev;
}

OrderingConfiguration make_base_config() {
    OrderingConfiguration cfg;
    cfg.source_priorities = {{"itch", 1}, {"ouch", 2}, {"fix", 3}};
    cfg.tie_breakers = {
        TieBreakerType::SourcePriority,
        TieBreakerType::SourceId,
        TieBreakerType::SourceSequence,
        TieBreakerType::StableInputOrdinal
    };
    return cfg;
}

std::vector<OrderingKeyEntry> run_policy(
    const IEventOrderingPolicy& policy,
    const std::vector<NormalizedMarketEvent>& events,
    const OrderingConfiguration& cfg,
    OrderingDiagnosticsCollector& diagnostics) {
    SourcePriorityResolver resolver(cfg);
    EventTieBreaker tie_breaker(cfg);
    auto entries = policy.precompute_keys(events, cfg, resolver, diagnostics);
    std::stable_sort(entries.begin(), entries.end(), [&](const auto& a, const auto& b) {
        return policy.compare(a, b, tie_breaker);
    });
    return entries;
}

TEST(OrderingPoliciesTest, SequenceFirstOrdersDescendingAndAscendingInputs) {
    auto cfg = make_base_config();
    cfg.mode = OrderingMode::SequenceFirst;
    SequenceOrderingPolicy policy;
    OrderingDiagnosticsCollector diagnostics;

    std::vector<NormalizedMarketEvent> events = {
        make_event("e3", "itch", "AAPL", 30, 3000),
        make_event("e1", "itch", "AAPL", 10, 1000),
        make_event("e2", "itch", "AAPL", 20, 2000),
    };

    const auto sorted = run_policy(policy, events, cfg, diagnostics);
    ASSERT_EQ(sorted.size(), 3u);
    EXPECT_EQ(sorted[0].event->event_id, "e1");
    EXPECT_EQ(sorted[1].event->event_id, "e2");
    EXPECT_EQ(sorted[2].event->event_id, "e3");
    EXPECT_EQ(diagnostics.error_count(), 0u);
}

TEST(OrderingPoliciesTest, SequenceFirstIsolatesIndependentScopes) {
    auto cfg = make_base_config();
    cfg.sequence_scope_mode = SequenceScopeMode::PerSourceInstrument;
    SequenceOrderingPolicy policy;
    OrderingDiagnosticsCollector diagnostics;

    std::vector<NormalizedMarketEvent> events = {
        make_event("a2", "itch", "AAPL", 2, 200),
        make_event("m1", "itch", "MSFT", 1, 100),
        make_event("a1", "itch", "AAPL", 1, 150),
    };

    const auto sorted = run_policy(policy, events, cfg, diagnostics);
    ASSERT_EQ(sorted.size(), 3u);
    EXPECT_NE(sorted[0].scope_id, sorted[2].scope_id);
    EXPECT_EQ(sorted[0].scope_id, "itch|MSFT");
    EXPECT_EQ(sorted[1].scope_id, "itch|AAPL");
}

TEST(OrderingPoliciesTest, SequenceFirstHandlesMissingSequenceWithRejectAndFallback) {
    auto cfg = make_base_config();
    cfg.missing_sequence_policy = MissingFieldPolicy::Reject;
    SequenceOrderingPolicy policy;
    OrderingDiagnosticsCollector diagnostics;

    std::vector<NormalizedMarketEvent> events = {
        make_event("e_missing", "itch", "AAPL", std::nullopt, 500),
        make_event("e_ok", "itch", "AAPL", 1, 1000),
    };

    const auto sorted_reject = run_policy(policy, events, cfg, diagnostics);
    ASSERT_EQ(sorted_reject.size(), 2u);
    EXPECT_TRUE(sorted_reject[0].accepted);
    EXPECT_FALSE(sorted_reject[1].accepted);
    EXPECT_GE(diagnostics.error_count(), 1u);

    cfg.missing_sequence_policy = MissingFieldPolicy::Fallback;
    OrderingDiagnosticsCollector fb_diag;
    const auto sorted_fb = run_policy(policy, events, cfg, fb_diag);
    ASSERT_EQ(sorted_fb.size(), 2u);
    EXPECT_TRUE(sorted_fb[0].valid_primary_key);
    EXPECT_TRUE(sorted_fb[1].valid_primary_key);
}

TEST(OrderingPoliciesTest, TimestampFirstOrdersByExchangeAndFallsBackToReceive) {
    auto cfg = make_base_config();
    cfg.mode = OrderingMode::TimestampFirst;
    cfg.primary_timestamp_field = TimestampField::Exchange;
    cfg.fallback_timestamp_fields = {TimestampField::Receive, TimestampField::Ingestion};
    cfg.missing_timestamp_policy = MissingFieldPolicy::Fallback;

    TimestampOrderingPolicy policy;
    OrderingDiagnosticsCollector diagnostics;

    std::vector<NormalizedMarketEvent> events = {
        make_event("e3", "itch", "AAPL", 1, 3000),
        make_event("e2_fb", "itch", "AAPL", 2, std::nullopt, 2000),
        make_event("e1", "itch", "AAPL", 3, 1000),
    };

    const auto sorted = run_policy(policy, events, cfg, diagnostics);
    ASSERT_EQ(sorted.size(), 3u);
    EXPECT_EQ(sorted[0].event->event_id, "e1");
    EXPECT_EQ(sorted[1].event->event_id, "e2_fb");
    EXPECT_EQ(sorted[2].event->event_id, "e3");
    EXPECT_EQ(diagnostics.warning_count(), 1u);
}

TEST(OrderingPoliciesTest, TimestampFirstBreaksIdenticalTimestampsDeterministically) {
    auto cfg = make_base_config();
    cfg.mode = OrderingMode::TimestampFirst;
    TimestampOrderingPolicy policy;
    OrderingDiagnosticsCollector diagnostics;

    std::vector<NormalizedMarketEvent> events = {
        make_event("fix_ev", "fix", "AAPL", 1, 5000),
        make_event("itch_ev", "itch", "AAPL", 2, 5000),
        make_event("ouch_ev", "ouch", "AAPL", 1, 5000),
    };

    const auto sorted = run_policy(policy, events, cfg, diagnostics);
    ASSERT_EQ(sorted.size(), 3u);
    EXPECT_EQ(sorted[0].event->event_id, "itch_ev");
    EXPECT_EQ(sorted[1].event->event_id, "ouch_ev");
    EXPECT_EQ(sorted[2].event->event_id, "fix_ev");
}

TEST(OrderingPoliciesTest, CompositeOrdersByTimestampThenSourcePriorityThenSequence) {
    auto cfg = make_base_config();
    cfg.mode = OrderingMode::Composite;
    CompositeOrderingPolicy policy;
    OrderingDiagnosticsCollector diagnostics;

    std::vector<NormalizedMarketEvent> events = {
        make_event("ouch_2", "ouch", "AAPL", 2, 1000),
        make_event("itch_2", "itch", "AAPL", 2, 1000),
        make_event("itch_1", "itch", "AAPL", 1, 1000),
        make_event("early", "fix", "AAPL", 9, 500),
    };

    const auto sorted = run_policy(policy, events, cfg, diagnostics);
    ASSERT_EQ(sorted.size(), 4u);
    EXPECT_EQ(sorted[0].event->event_id, "early");
    EXPECT_EQ(sorted[1].event->event_id, "itch_1");
    EXPECT_EQ(sorted[2].event->event_id, "itch_2");
    EXPECT_EQ(sorted[3].event->event_id, "ouch_2");
}

} // namespace
