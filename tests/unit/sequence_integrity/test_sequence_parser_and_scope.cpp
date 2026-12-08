#include <gtest/gtest.h>

#include <limits>
#include <unordered_map>

#include "ingestion/sequence_integrity/sequence_config.hpp"
#include "ingestion/sequence_integrity/sequence_parser.hpp"
#include "ingestion/sequence_integrity/sequence_scope.hpp"
#include "ingestion/sequence_integrity/sequence_scope_resolver.hpp"
#include "ingestion/sequence_integrity/sequence_types.hpp"

namespace lob::ingestion::sequence_integrity {
namespace {

TEST(SequenceParserTest, ParsesValidUint32AndUint64Values) {
    SequenceParser parser;

    auto p32 = parser.parse_uint32(42u);
    EXPECT_TRUE(p32.valid());
    EXPECT_EQ(p32.status, SequenceParseStatus::Parsed);
    EXPECT_EQ(p32.numeric_type, SequenceNumericType::Uint32);
    ASSERT_TRUE(p32.value.has_value());
    EXPECT_EQ(*p32.value, 42u);
    EXPECT_EQ(p32.raw_value, "42");

    auto p64 = parser.parse_value(std::numeric_limits<std::uint64_t>::max(), SequenceNumericType::Uint64);
    EXPECT_TRUE(p64.valid());
    EXPECT_EQ(p64.status, SequenceParseStatus::Parsed);
    ASSERT_TRUE(p64.value.has_value());
    EXPECT_EQ(*p64.value, std::numeric_limits<std::uint64_t>::max());

    auto overflow32 = parser.parse_value(
        static_cast<std::uint64_t>(std::numeric_limits<std::uint32_t>::max()) + 1u,
        SequenceNumericType::Uint32);
    EXPECT_FALSE(overflow32.valid());
    EXPECT_EQ(overflow32.status, SequenceParseStatus::Overflow);
    EXPECT_FALSE(overflow32.value.has_value());
}

TEST(SequenceParserTest, ParsesValidNumericStringsAndPreservesRawValue) {
    SequenceParser parser;

    auto p = parser.parse_string("  123456789  ", SequenceNumericType::Uint64, "seq");
    EXPECT_TRUE(p.valid());
    EXPECT_EQ(p.status, SequenceParseStatus::Parsed);
    ASSERT_TRUE(p.value.has_value());
    EXPECT_EQ(*p.value, 123456789u);
    EXPECT_EQ(p.raw_value, "  123456789  ");
    EXPECT_EQ(p.source_field, "seq");

    auto zero = parser.parse_string("0", SequenceNumericType::Uint32);
    EXPECT_TRUE(zero.valid());
    ASSERT_TRUE(zero.value.has_value());
    EXPECT_EQ(*zero.value, 0u);
}

TEST(SequenceParserTest, RejectsEmptyNegativeFractionalOverflowAndMalformedStrings) {
    SequenceParser parser;

    auto empty = parser.parse_string("   ");
    EXPECT_FALSE(empty.valid());
    EXPECT_EQ(empty.status, SequenceParseStatus::Empty);

    auto neg = parser.parse_string("-15");
    EXPECT_FALSE(neg.valid());
    EXPECT_EQ(neg.status, SequenceParseStatus::Negative);
    EXPECT_EQ(neg.raw_value, "-15");

    auto frac = parser.parse_string("12.34");
    EXPECT_FALSE(frac.valid());
    EXPECT_EQ(frac.status, SequenceParseStatus::Fractional);
    EXPECT_EQ(frac.raw_value, "12.34");

    auto overflow64 = parser.parse_string("18446744073709551616", SequenceNumericType::Uint64);
    EXPECT_FALSE(overflow64.valid());
    EXPECT_EQ(overflow64.status, SequenceParseStatus::Overflow);

    auto overflow32 = parser.parse_string("4294967296", SequenceNumericType::Uint32);
    EXPECT_FALSE(overflow32.valid());
    EXPECT_EQ(overflow32.status, SequenceParseStatus::Overflow);

    auto malformed = parser.parse_string("12abc");
    EXPECT_FALSE(malformed.valid());
    EXPECT_EQ(malformed.status, SequenceParseStatus::Malformed);
    EXPECT_EQ(malformed.raw_value, "12abc");
}

TEST(SequenceParserTest, ParsesRecordFromSourceSequenceAndMetadataField) {
    SequenceParser parser;
    SequencePolicy policy;

    sources::RawMarketRecord rec;
    rec.source_id = "src_a";
    rec.source_sequence = 9001u;
    auto from_primary = parser.parse_record(rec, policy);
    EXPECT_TRUE(from_primary.valid());
    ASSERT_TRUE(from_primary.value.has_value());
    EXPECT_EQ(*from_primary.value, 9001u);
    EXPECT_EQ(from_primary.source_field, "source_sequence");

    // Missing when neither source_sequence nor metadata is present
    sources::RawMarketRecord missing_rec;
    missing_rec.source_id = "src_a";
    auto missing = parser.parse_record(missing_rec, policy);
    EXPECT_FALSE(missing.valid());
    EXPECT_EQ(missing.status, SequenceParseStatus::Missing);

    // Configured metadata field
    policy.sequence_field = "feed_seq";
    sources::RawMarketRecord meta_rec;
    meta_rec.source_id = "src_a";
    meta_rec.source_metadata = R"({"feed_seq": "777"})";
    auto from_meta = parser.parse_record(meta_rec, policy);
    EXPECT_TRUE(from_meta.valid());
    ASSERT_TRUE(from_meta.value.has_value());
    EXPECT_EQ(*from_meta.value, 777u);
    EXPECT_EQ(from_meta.source_field, "feed_seq");

    // Malformed vs missing in metadata
    meta_rec.source_metadata = R"({"feed_seq": "not_a_number"})";
    auto bad_meta = parser.parse_record(meta_rec, policy);
    EXPECT_FALSE(bad_meta.valid());
    EXPECT_EQ(bad_meta.status, SequenceParseStatus::Malformed);

    meta_rec.source_metadata = R"({"feed_seq": -5})";
    auto neg_meta = parser.parse_record(meta_rec, policy);
    EXPECT_FALSE(neg_meta.valid());
    EXPECT_EQ(neg_meta.status, SequenceParseStatus::Negative);

    meta_rec.source_metadata = R"({"feed_seq": 10.5})";
    auto frac_meta = parser.parse_record(meta_rec, policy);
    EXPECT_FALSE(frac_meta.valid());
    EXPECT_EQ(frac_meta.status, SequenceParseStatus::Fractional);
}

TEST(SequenceScopeTest, CanonicalIdAndHashAreDeterministic) {
    SequenceScopeKey k1;
    k1.source_id = "feed_1";
    k1.venue_id = "XNAS";
    k1.instrument_id = "AAPL";

    SequenceScopeKey k2 = k1;
    EXPECT_EQ(k1, k2);
    EXPECT_EQ(k1.canonical_id(), "src=feed_1|venue=XNAS|inst=AAPL");
    EXPECT_EQ(std::hash<SequenceScopeKey>{}(k1), std::hash<SequenceScopeKey>{}(k2));

    std::unordered_map<SequenceScopeKey, int> map;
    map[k1] = 10;
    EXPECT_EQ(map[k2], 10);

    SequenceScopeKey empty_key;
    EXPECT_TRUE(empty_key.empty());
    EXPECT_EQ(empty_key.canonical_id(), "global");
}

TEST(SequenceScopeResolverTest, ResolvesConfiguredDimensionsFromRecordAndMetadata) {
    SequenceScopeResolver resolver;
    SequencePolicy policy;
    policy.scope_dimensions = {
        SequenceScopeDimension::Source,
        SequenceScopeDimension::Venue,
        SequenceScopeDimension::Channel,
        SequenceScopeDimension::Instrument,
        SequenceScopeDimension::Session,
        SequenceScopeDimension::Partition
    };

    sources::RawMarketRecord rec;
    rec.source_id = "mock_provider_01";
    rec.source_instrument_id = "AAPL.O";
    rec.internal_instrument_id = "EQ_AAPL";
    rec.source_metadata = R"({"venue":"XNAS","channel":"ITCH_A","session_id":"20261204","partition":"p0"})";

    auto res = resolver.resolve(rec, policy);
    ASSERT_TRUE(res.ok());
    EXPECT_EQ(res.value().source_id, "mock_provider_01");
    EXPECT_EQ(res.value().venue_id, "XNAS");
    EXPECT_EQ(res.value().channel_id, "ITCH_A");
    EXPECT_EQ(res.value().instrument_id, "EQ_AAPL");
    EXPECT_EQ(res.value().session_id, "20261204");
    EXPECT_EQ(res.value().partition_id, "p0");
    EXPECT_EQ(
        res.value().canonical_id(),
        "src=mock_provider_01|venue=XNAS|chan=ITCH_A|inst=EQ_AAPL|sess=20261204|part=p0");
}

TEST(SequenceScopeResolverTest, FailsWhenRequiredDimensionIsMissing) {
    SequenceScopeResolver resolver;
    SequencePolicy policy;
    policy.scope_dimensions = {
        SequenceScopeDimension::Source,
        SequenceScopeDimension::Channel
    };

    sources::RawMarketRecord rec;
    rec.source_id = "src_a";
    rec.source_metadata = R"({"venue":"XNAS"})";

    auto res = resolver.resolve(rec, policy);
    EXPECT_FALSE(res.ok());
    EXPECT_EQ(res.error().code, "SEQ_SCOPE_MISSING_DIMENSION");
}

TEST(SequenceConfigLoaderTest, LoadsValidConfigWithPerSourceOverrides) {
    const nlohmann::json j = {
        {"sequence_integrity", {{"config_version", "1.0.0"}, {"enabled", true}}},
        {"default_policy", {
            {"numeric_type", "uint64"},
            {"sequence_field", "source_sequence"},
            {"expected_step", 1},
            {"scope_dimensions", {"source", "instrument"}},
            {"burst_gap_threshold", 5},
            {"large_gap_threshold", 100},
            {"catastrophic_gap_threshold", 10000}
        }},
        {"sources", {
            {"mock_provider_01", {
                {"numeric_type", "uint32"},
                {"sequence_field", "feed_seq"},
                {"scope_dimensions", {"source", "venue", "instrument"}},
                {"duplicate_disposition", "quarantine"}
            }}
        }}
    };

    auto loaded = SequenceConfigLoader::load_from_json(j);
    ASSERT_TRUE(loaded.ok());
    const auto& cfg = loaded.value();
    EXPECT_EQ(cfg.config_version, "1.0.0");
    EXPECT_EQ(cfg.for_source("unknown_src").numeric_type, SequenceNumericType::Uint64);
    EXPECT_EQ(cfg.for_source("mock_provider_01").numeric_type, SequenceNumericType::Uint32);
    EXPECT_EQ(cfg.for_source("mock_provider_01").sequence_field, "feed_seq");
    EXPECT_EQ(cfg.for_source("mock_provider_01").duplicate_disposition, SequenceDisposition::Quarantine);
}

TEST(SequenceConfigLoaderTest, RejectsInvalidConfigurationValues) {
    const nlohmann::json bad_type = {
        {"default_policy", {{"numeric_type", "int128"}}}
    };
    EXPECT_FALSE(SequenceConfigLoader::load_from_json(bad_type).ok());

    const nlohmann::json dup_scope = {
        {"default_policy", {{"scope_dimensions", {"source", "source"}}}}
    };
    EXPECT_FALSE(SequenceConfigLoader::load_from_json(dup_scope).ok());

    const nlohmann::json bad_thresholds = {
        {"default_policy", {
            {"burst_gap_threshold", 50},
            {"large_gap_threshold", 10}
        }}
    };
    EXPECT_FALSE(SequenceConfigLoader::load_from_json(bad_thresholds).ok());
}

} // namespace
} // namespace lob::ingestion::sequence_integrity
