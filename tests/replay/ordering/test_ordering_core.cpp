#include <gtest/gtest.h>

#include "replay/ordering/event_tie_breaker.hpp"
#include "replay/ordering/ordering_config.hpp"
#include "replay/ordering/ordering_diagnostics.hpp"
#include "replay/ordering/ordering_types.hpp"
#include "replay/ordering/source_priority_resolver.hpp"

namespace {

using namespace lob::replay::ordering;
using lob::ingestion::event_normalization::NormalizedMarketEvent;

TEST(OrderingConfigTest, LoadsValidJsonAndComputesDeterministicFingerprint) {
    const std::string json_a = R"({
        "config_version": "1.0.0",
        "mode": "SequenceFirst",
        "primary_timestamp_field": "Exchange",
        "fallback_timestamp_fields": ["Receive", "Ingestion"],
        "sequence_scope_mode": "PerSourceInstrument",
        "missing_timestamp_policy": "Fallback",
        "missing_sequence_policy": "Fallback",
        "unknown_source_policy": "Reject",
        "default_unknown_source_priority": 1000,
        "allow_negative_priorities": false,
        "allow_equal_priorities": true,
        "source_priorities": {"b": 2, "a": 1},
        "tie_breakers": ["SourcePriority", "SourceId", "StableInputOrdinal"]
    })";

    const std::string json_b = R"({
        "tie_breakers": ["SourcePriority", "SourceId", "StableInputOrdinal"],
        "source_priorities": {"a": 1, "b": 2},
        "allow_equal_priorities": true,
        "allow_negative_priorities": false,
        "default_unknown_source_priority": 1000,
        "unknown_source_policy": "Reject",
        "missing_sequence_policy": "Fallback",
        "missing_timestamp_policy": "Fallback",
        "sequence_scope_mode": "PerSourceInstrument",
        "fallback_timestamp_fields": ["Receive", "Ingestion"],
        "primary_timestamp_field": "Exchange",
        "mode": "SequenceFirst",
        "config_version": "1.0.0"
    })";

    auto res_a = OrderingConfigLoader::load_from_json_string(json_a);
    auto res_b = OrderingConfigLoader::load_from_json_string(json_b);
    ASSERT_TRUE(res_a.ok()) << res_a.error().message;
    ASSERT_TRUE(res_b.ok()) << res_b.error().message;
    EXPECT_FALSE(res_a.value().configuration_fingerprint.empty());
    EXPECT_EQ(res_a.value().configuration_fingerprint, res_b.value().configuration_fingerprint);
}

TEST(OrderingConfigTest, RejectsNegativePriorityWhenDisallowed) {
    const std::string bad_json = R"({
        "allow_negative_priorities": false,
        "source_priorities": {"feed_a": -1},
        "tie_breakers": ["SourcePriority"]
    })";

    auto res = OrderingConfigLoader::load_from_json_string(bad_json);
    EXPECT_FALSE(res.ok());
    EXPECT_EQ(res.error().code, "CONFIG_NEGATIVE_SOURCE_PRIORITY");
}

TEST(OrderingConfigTest, RejectsFallbackPolicyWithoutFallbackFields) {
    const std::string bad_json = R"({
        "missing_timestamp_policy": "Fallback",
        "fallback_timestamp_fields": [],
        "tie_breakers": ["StableInputOrdinal"]
    })";

    auto res = OrderingConfigLoader::load_from_json_string(bad_json);
    EXPECT_FALSE(res.ok());
    EXPECT_EQ(res.error().code, "CONFIG_MISSING_FALLBACK_FIELDS");
}

TEST(SourcePriorityResolverTest, ResolvesKnownAndUnknownSources) {
    OrderingConfiguration cfg;
    cfg.source_priorities["primary"] = 1;
    cfg.source_priorities["backup"] = 2;
    cfg.unknown_source_policy = UnknownSourcePolicy::AssignDefaultPriority;
    cfg.default_unknown_source_priority = 500;

    SourcePriorityResolver resolver(cfg);
    auto p1 = resolver.resolve("primary");
    EXPECT_TRUE(p1.known_source);
    EXPECT_TRUE(p1.accepted);
    EXPECT_EQ(p1.priority, 1);

    auto p_unknown = resolver.resolve("rogue_feed");
    EXPECT_FALSE(p_unknown.known_source);
    EXPECT_TRUE(p_unknown.accepted);
    EXPECT_EQ(p_unknown.priority, 500);
}

TEST(EventTieBreakerTest, BreaksTiesDeterministicallyAndRecordsReason) {
    OrderingConfiguration cfg;
    cfg.tie_breakers = {
        TieBreakerType::SourcePriority,
        TieBreakerType::SourceId,
        TieBreakerType::SourceSequence,
        TieBreakerType::StableInputOrdinal
    };
    EventTieBreaker tie_breaker(cfg);

    NormalizedMarketEvent ev1;
    ev1.source.source_id = "feed_b";
    ev1.sequence.sequence_number = 10;

    NormalizedMarketEvent ev2;
    ev2.source.source_id = "feed_a";
    ev2.sequence.sequence_number = 10;

    TieBreakCandidate c1{&ev1, 1, "S1", 0};
    TieBreakCandidate c2{&ev2, 2, "S1", 1};

    auto cmp_prio = tie_breaker.compare(c1, c2);
    EXPECT_LT(cmp_prio.ordering, 0);
    EXPECT_EQ(cmp_prio.tie_break_reason, "SourcePriority");
    EXPECT_TRUE(tie_breaker.is_less(c1, c2));
    EXPECT_FALSE(tie_breaker.is_less(c2, c1));

    // Equal priority -> falls back to SourceId
    c2.source_priority = 1;
    auto cmp_src = tie_breaker.compare(c1, c2);
    EXPECT_GT(cmp_src.ordering, 0); // "feed_b" > "feed_a"
    EXPECT_EQ(cmp_src.tie_break_reason, "SourceId");
}

TEST(OrderingDiagnosticsCollectorTest, TracksCountsAndPopulatesSummary) {
    OrderingDiagnosticsCollector collector;
    collector.record(OrderingDiagnosticCode::UNKNOWN_SOURCE,
                     DiagnosticSeverity::Warning,
                     "Unknown source",
                     0, "ev1", "src1", "AAPL", "scope1");
    collector.record(OrderingDiagnosticCode::MISSING_SEQUENCE_NUMBER,
                     DiagnosticSeverity::Error,
                     "Missing seq",
                     1, "ev2", "src2", "AAPL", "scope2");

    OrderingSummary summary;
    collector.populate_summary(summary);
    EXPECT_EQ(summary.warning_count, 1u);
    EXPECT_EQ(summary.error_count, 1u);
    EXPECT_EQ(summary.fatal_count, 0u);
    EXPECT_EQ(summary.diagnostics_by_code["UNKNOWN_SOURCE"], 1u);
    EXPECT_EQ(summary.diagnostics_by_code["MISSING_SEQUENCE_NUMBER"], 1u);
}

} // namespace
