#include <gtest/gtest.h>

#include <nlohmann/json.hpp>

#include "ingestion/event_normalization/event_types.hpp"
#include "ingestion/event_normalization/instrument_id_resolver.hpp"
#include "ingestion/event_normalization/instrument_reference.hpp"
#include "ingestion/event_normalization/mapping_profile.hpp"
#include "ingestion/event_normalization/mapping_profile_registry.hpp"
#include "ingestion/event_normalization/normalized_event.hpp"
#include "ingestion/event_normalization/side_normalizer.hpp"

namespace lob::ingestion::event_normalization {
namespace {

MappingProfile make_basic_profile(const std::string& id = "test_profile") {
    MappingProfile p;
    p.profile_id = id;
    p.version = "1.0.0";
    p.source_id = "src_a";
    p.provider_id = "prov_a";
    p.feed_id = "feed_l3";
    p.case_insensitive_matching = true;
    p.event_actions = {
        {"ADD", CanonicalEventType::AddOrder},
        {"CANCEL", CanonicalEventType::CancelOrder},
        {"MODIFY", CanonicalEventType::ModifyOrder},
        {"TRADE", CanonicalEventType::Trade},
        {"SNAPSHOT", CanonicalEventType::DepthSnapshot}
    };
    p.side_mapping = {
        {"BUY", CanonicalSide::Buy},
        {"B", CanonicalSide::Buy},
        {"SELL", CanonicalSide::Sell},
        {"S", CanonicalSide::Sell}
    };
    p.book_side_mapping = {
        {"BID", CanonicalSide::Buy},
        {"ASK", CanonicalSide::Sell}
    };
    p.aggressor_side_mapping = {
        {"BUYER", AggressorSide::BuyerInitiated},
        {"SELLER", AggressorSide::SellerInitiated},
        {"NONE", AggressorSide::Unknown}
    };
    return p;
}

TEST(EventTypesTest, EnumToStringAndSequenceBridge) {
    EXPECT_EQ(to_string(CanonicalEventType::AddOrder), "AddOrder");
    EXPECT_EQ(to_string(CanonicalSide::Buy), "Buy");
    EXPECT_EQ(to_string(SideContext::AggressorSide), "AggressorSide");
    EXPECT_EQ(to_string(AggressorSide::BuyerInitiated), "BuyerInitiated");
    EXPECT_EQ(to_string(CancellationSemantics::LevelReduction), "LevelReduction");
    EXPECT_EQ(to_string(ModificationType::PriceAndQuantity), "PriceAndQuantity");
    EXPECT_EQ(to_string(ModificationSemantics::CancelReplace), "CancelReplace");
    EXPECT_EQ(to_string(TradeCondition::Correction), "Correction");
    EXPECT_EQ(to_string(SnapshotType::FullDepth), "FullDepth");
    EXPECT_EQ(to_string(SnapshotCompleteness::Complete), "Complete");
    EXPECT_EQ(to_string(PriceRepresentation::DecimalString), "DecimalString");
    EXPECT_EQ(to_string(QuantityRepresentation::LotBased), "LotBased");
    EXPECT_EQ(to_string(ConversionPolicy::StrictGrid), "StrictGrid");
    EXPECT_EQ(to_string(NormalizationStatus::Normalized), "Normalized");
    EXPECT_EQ(to_string(NormalizationErrorCode::UNKNOWN_EVENT_TYPE), "UNKNOWN_EVENT_TYPE");
    EXPECT_EQ(to_string(NormalizationErrorCode::METADATA_VERSION_UNAVAILABLE), "METADATA_VERSION_UNAVAILABLE");

    sequence_integrity::SequenceIntegrityEventResult seq_res;
    seq_res.parsed_sequence.value = 42;
    seq_res.scope = sequence_integrity::SequenceScopeKey{"csv_historical_01", "", "", "EQ_NSE_RELIANCE", "", ""};
    seq_res.ordering.classification = sequence_integrity::OrderingClassification::InOrder;
    seq_res.continuity.new_state = sequence_integrity::ContinuityState::Continuous;
    seq_res.final_disposition = sequence_integrity::SequenceDisposition::Accept;
    seq_res.payload_fingerprint = "fp_abc";

    const auto bridged = NormalizedSequenceMetadata::from_sequence_result(seq_res);
    ASSERT_TRUE(bridged.sequence_number.has_value());
    EXPECT_EQ(*bridged.sequence_number, 42U);
    EXPECT_EQ(bridged.scope_id, "src=csv_historical_01|inst=EQ_NSE_RELIANCE");
    EXPECT_EQ(bridged.ordering, sequence_integrity::OrderingClassification::InOrder);
    EXPECT_EQ(bridged.continuity_state, sequence_integrity::ContinuityState::Continuous);
    EXPECT_FALSE(bridged.has_gap);
    EXPECT_FALSE(bridged.is_out_of_order);
    EXPECT_FALSE(bridged.is_duplicate);
    EXPECT_EQ(bridged.payload_fingerprint, "fp_abc");
}

TEST(MappingProfileRegistryTest, LoadValidJsonAndResolvePrecedence) {
    const nlohmann::json cfg = {
        {"config_version", "2.1.0"},
        {"profiles", {
            {
                {"profile_id", "default_prof"},
                {"version", "1.0.0"},
                {"source_id", ""},
                {"provider_id", ""},
                {"feed_id", ""},
                {"event_actions", {{"ADD", "AddOrder"}, {"TRADE", "Trade"}}},
                {"side_mapping", {{"BUY", "Buy"}, {"SELL", "Sell"}}}
            },
            {
                {"profile_id", "source_only"},
                {"version", "1.1.0"},
                {"source_id", "csv_01"},
                {"provider_id", ""},
                {"feed_id", ""},
                {"event_actions", {{"NEW", "AddOrder"}}},
                {"side_mapping", {{"B", "Buy"}, {"S", "Sell"}}}
            },
            {
                {"profile_id", "source_provider_feed"},
                {"version", "1.2.0"},
                {"source_id", "csv_01"},
                {"provider_id", "prov_x"},
                {"feed_id", "l3"},
                {"event_actions", {{"INSERT", "AddOrder"}}},
                {"side_mapping", {{"1", "Buy"}, {"2", "Sell"}}}
            }
        }}
    };

    MappingProfileRegistry registry;
    auto res = registry.load_from_json(cfg);
    ASSERT_TRUE(res.ok()) << res.error().message;
    EXPECT_EQ(registry.config_version(), "2.1.0");
    EXPECT_EQ(registry.size(), 3U);

    auto exact = registry.resolve("csv_01", "prov_x", "l3");
    ASSERT_TRUE(exact.has_value());
    EXPECT_EQ(exact->profile_id, "source_provider_feed");

    auto fallback_src = registry.resolve("csv_01", "other_prov", "l2");
    ASSERT_TRUE(fallback_src.has_value());
    EXPECT_EQ(fallback_src->profile_id, "source_only");

    auto fallback_default = registry.resolve("unknown_src", "other_prov", "");
    ASSERT_TRUE(fallback_default.has_value());
    EXPECT_EQ(fallback_default->profile_id, "default_prof");
}

TEST(MappingProfileRegistryTest, RejectsMissingMappingsAndConflictingAliases) {
    // Missing side_mapping
    {
        const nlohmann::json bad = {
            {"profiles", {
                {
                    {"profile_id", "missing_sides"},
                    {"version", "1.0.0"},
                    {"event_actions", {{"ADD", "AddOrder"}}}
                }
            }}
        };
        MappingProfileRegistry reg;
        auto res = reg.load_from_json(bad);
        EXPECT_FALSE(res.ok());
    }

    // Conflicting case-insensitive aliases ("buy" -> Buy, "BUY" -> Sell)
    {
        const nlohmann::json conflict = {
            {"profiles", {
                {
                    {"profile_id", "conflict_prof"},
                    {"version", "1.0.0"},
                    {"case_insensitive_matching", true},
                    {"event_actions", {{"ADD", "AddOrder"}}},
                    {"side_mapping", {{"buy", "Buy"}, {"BUY", "Sell"}}}
                }
            }}
        };
        MappingProfileRegistry reg;
        auto res = reg.load_from_json(conflict);
        EXPECT_FALSE(res.ok());
    }

    // Duplicate scope rejected
    {
        MappingProfileRegistry reg;
        EXPECT_TRUE(reg.register_profile(make_basic_profile("p1")).ok());
        auto dup = reg.register_profile(make_basic_profile("p2"));
        EXPECT_FALSE(dup.ok());
    }
}

TEST(InstrumentIdResolverTest, DirectQualifiedAliasAmbiguityAndTemporalVersioning) {
    InstrumentIdResolver resolver;

    // Version 1 of EQ_NSE_RELIANCE: [1000, 2000), tick_size = 0.05
    InstrumentReference rel_v1;
    rel_v1.instrument_id = "EQ_NSE_RELIANCE";
    rel_v1.venue_id = "NSE";
    rel_v1.symbol = "RELIANCE";
    rel_v1.tick_size_str = "0.05";
    rel_v1.lot_size_str = "1";
    rel_v1.valid_from_ns = 1000;
    rel_v1.valid_to_ns = 2000;
    rel_v1.metadata_version = "v1";
    ASSERT_TRUE(resolver.register_instrument(rel_v1).ok());

    // Version 2 of EQ_NSE_RELIANCE: [2000, 3000), tick_size = 0.01
    InstrumentReference rel_v2 = rel_v1;
    rel_v2.tick_size_str = "0.01";
    rel_v2.valid_from_ns = 2000;
    rel_v2.valid_to_ns = 3000;
    rel_v2.metadata_version = "v2";
    ASSERT_TRUE(resolver.register_instrument(rel_v2).ok());

    // Second instrument for ambiguity testing
    InstrumentReference other;
    other.instrument_id = "EQ_BSE_RELIANCE";
    other.venue_id = "BSE";
    other.symbol = "RELIANCE";
    other.tick_size_str = "0.05";
    other.lot_size_str = "1";
    other.valid_from_ns = 1000;
    other.metadata_version = "v1";
    ASSERT_TRUE(resolver.register_instrument(other).ok());

    // Qualified aliases
    InstrumentAlias nse_alias;
    nse_alias.alias_symbol = "RELIANCE";
    nse_alias.instrument_id = "EQ_NSE_RELIANCE";
    nse_alias.exchange_id = "NSE";
    ASSERT_TRUE(resolver.register_alias(nse_alias).ok());

    InstrumentAlias bse_alias;
    bse_alias.alias_symbol = "RELIANCE";
    bse_alias.instrument_id = "EQ_BSE_RELIANCE";
    bse_alias.exchange_id = "BSE";
    ASSERT_TRUE(resolver.register_alias(bse_alias).ok());

    // Ambiguous unqualified aliases for "AMBIG"
    ASSERT_TRUE(resolver.register_alias(InstrumentAlias{"AMBIG", "EQ_NSE_RELIANCE", "", "", "", std::nullopt, std::nullopt}).ok());
    ASSERT_TRUE(resolver.register_alias(InstrumentAlias{"AMBIG", "EQ_BSE_RELIANCE", "", "", "", std::nullopt, std::nullopt}).ok());

    // Direct lookup at t=1500 -> v1 (tick 0.05)
    {
        InstrumentResolutionQuery q;
        q.raw_instrument_id = "EQ_NSE_RELIANCE";
        q.event_time_ns = 1500;
        const auto res = resolver.resolve(q);
        ASSERT_TRUE(res.ok);
        EXPECT_EQ(res.matched_by, "direct_id");
        EXPECT_EQ(res.instrument->metadata_version, "v1");
        EXPECT_EQ(res.instrument->tick_size_str, "0.05");
    }

    // Temporal version change at t=2000 -> v2 (tick 0.01)
    {
        InstrumentResolutionQuery q;
        q.raw_instrument_id = "RELIANCE";
        q.exchange_id = "NSE";
        q.event_time_ns = 2000;
        const auto res = resolver.resolve(q);
        ASSERT_TRUE(res.ok);
        EXPECT_EQ(res.matched_by, "qualified_alias");
        EXPECT_EQ(res.instrument->instrument_id, "EQ_NSE_RELIANCE");
        EXPECT_EQ(res.instrument->metadata_version, "v2");
        EXPECT_EQ(res.instrument->tick_size_str, "0.01");
    }

    // Expired at t=3000 -> EXPIRED_INSTRUMENT
    {
        InstrumentResolutionQuery q;
        q.raw_instrument_id = "RELIANCE";
        q.exchange_id = "NSE";
        q.event_time_ns = 3000;
        const auto res = resolver.resolve(q);
        EXPECT_FALSE(res.ok);
        ASSERT_TRUE(res.error.has_value());
        EXPECT_EQ(res.error->code, NormalizationErrorCode::EXPIRED_INSTRUMENT);
    }

    // Ambiguity rejection
    {
        InstrumentResolutionQuery q;
        q.raw_instrument_id = "AMBIG";
        q.event_time_ns = 1500;
        const auto res = resolver.resolve(q);
        EXPECT_FALSE(res.ok);
        ASSERT_TRUE(res.error.has_value());
        EXPECT_EQ(res.error->code, NormalizationErrorCode::AMBIGUOUS_INSTRUMENT);
        EXPECT_EQ(res.candidate_ids.size(), 2U);
    }

    // Unknown rejection
    {
        InstrumentResolutionQuery q;
        q.raw_instrument_id = "DOES_NOT_EXIST";
        q.event_time_ns = 1500;
        const auto res = resolver.resolve(q);
        EXPECT_FALSE(res.ok);
        ASSERT_TRUE(res.error.has_value());
        EXPECT_EQ(res.error->code, NormalizationErrorCode::UNKNOWN_INSTRUMENT);
    }
}

TEST(SideNormalizerTest, ContextAwareNormalizationAndNoAggressorInference) {
    MappingProfileRegistry reg;
    ASSERT_TRUE(reg.register_profile(make_basic_profile("side_prof")).ok());
    const auto* prof = reg.find_by_id("side_prof");
    ASSERT_NE(prof, nullptr);

    // OrderSide: case-insensitive + whitespace trimmed, original preserved
    {
        const auto res = SideNormalizer::normalize_order_side(" buy ", *prof);
        EXPECT_TRUE(res.ok);
        EXPECT_EQ(res.canonical_side, CanonicalSide::Buy);
        EXPECT_EQ(res.original_value, " buy ");
    }
    {
        const auto res = SideNormalizer::normalize_order_side("", *prof);
        EXPECT_FALSE(res.ok);
        ASSERT_TRUE(res.error.has_value());
        EXPECT_EQ(res.error->code, NormalizationErrorCode::MISSING_SIDE);
    }
    {
        const auto res = SideNormalizer::normalize_order_side("HOLD", *prof);
        EXPECT_FALSE(res.ok);
        ASSERT_TRUE(res.error.has_value());
        EXPECT_EQ(res.error->code, NormalizationErrorCode::INVALID_SIDE);
        EXPECT_EQ(res.original_value, "HOLD");
    }

    // BookSide uses book_side_mapping ("BID" -> Buy, "ASK" -> Sell)
    {
        const auto res = SideNormalizer::normalize_book_side("ask", *prof);
        EXPECT_TRUE(res.ok);
        EXPECT_EQ(res.canonical_side, CanonicalSide::Sell);
        EXPECT_EQ(res.original_value, "ask");
    }

    // AggressorSide: explicit mapping works
    {
        const auto res = SideNormalizer::normalize_aggressor_side("seller", *prof);
        EXPECT_TRUE(res.ok);
        EXPECT_EQ(res.aggressor_side, AggressorSide::SellerInitiated);
        EXPECT_EQ(res.original_value, "seller");
    }

    // AggressorSide: empty value NEVER inferred, preserved as Unknown with warning
    {
        const auto res = SideNormalizer::normalize_aggressor_side("", *prof, true);
        EXPECT_TRUE(res.ok);
        EXPECT_EQ(res.aggressor_side, AggressorSide::Unknown);
        EXPECT_EQ(res.original_value, "");
        EXPECT_FALSE(res.warnings.empty());
    }

    // AggressorSide: unknown disallowed -> error
    {
        const auto res = SideNormalizer::normalize_aggressor_side("", *prof, false);
        EXPECT_FALSE(res.ok);
        ASSERT_TRUE(res.error.has_value());
        EXPECT_EQ(res.error->code, NormalizationErrorCode::INVALID_AGGRESSOR_SIDE);
    }

    // AggressorSide: invalid token rejected
    {
        const auto res = SideNormalizer::normalize_aggressor_side("MYSTERY", *prof, true);
        EXPECT_FALSE(res.ok);
        ASSERT_TRUE(res.error.has_value());
        EXPECT_EQ(res.error->code, NormalizationErrorCode::INVALID_AGGRESSOR_SIDE);
    }
}

} // namespace
} // namespace lob::ingestion::event_normalization
