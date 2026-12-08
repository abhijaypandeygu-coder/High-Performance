#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>

#include "ingestion/sources/mapping/instrument_mapper.hpp"

namespace {

using namespace lob::ingestion::sources;
namespace fs = std::filesystem;

TEST(InstrumentMapperTest, ResolvesBySourceAndProviderAndTracksAudit) {
    const nlohmann::json j = {
        {"version", "2026.11"},
        {"mappings", {
            {
                {"internal_instrument_id", "EQ_NSE_RELIANCE"},
                {"internal_symbol", "RELIANCE"},
                {"source_identifier", "csv_01"},
                {"provider_identifier", "csv"},
                {"source_symbol", "RELIANCE.NS"},
                {"exchange", "NSE"},
                {"asset_class", "EQUITY"},
                {"currency", "INR"},
                {"tick_size", 0.05},
                {"lot_size", 1},
                {"status", "active"}
            },
            {
                {"internal_instrument_id", "EQ_NSE_RELIANCE"},
                {"internal_symbol", "RELIANCE"},
                {"source_identifier", "kite_01"},
                {"provider_identifier", "kite"},
                {"source_symbol", "RELIANCE-EQ"},
                {"exchange", "NSE"},
                {"asset_class", "EQUITY"},
                {"currency", "INR"},
                {"status", "active"}
            }
        }}
    };

    InstrumentMapper mapper;
    ASSERT_TRUE(mapper.load_from_json(j).ok());
    EXPECT_EQ(mapper.mapping_count(), 2u);

    auto r1 = mapper.resolve("csv_01", "csv", "RELIANCE.NS");
    ASSERT_TRUE(r1.ok());
    EXPECT_EQ(r1.value().entry.internal_instrument_id, "EQ_NSE_RELIANCE");
    EXPECT_EQ(r1.value().audit.config_version, "2026.11");
    EXPECT_EQ(r1.value().audit.resolution_status, ResolutionStatus::Resolved);

    auto r2 = mapper.resolve("", "kite", "RELIANCE-EQ");
    ASSERT_TRUE(r2.ok());
    EXPECT_EQ(r2.value().entry.internal_symbol, "RELIANCE");

    auto unk = mapper.resolve("csv_01", "csv", "UNKNOWN_SYM");
    EXPECT_FALSE(unk.ok());
    EXPECT_EQ(unk.error().code, "MAPPING_UNKNOWN_INSTRUMENT");
    EXPECT_EQ(mapper.unknown_count(), 1u);
}

TEST(InstrumentMapperTest, DetectsDuplicateAndConflictingMappings) {
    const nlohmann::json dup = {
        {"mappings", {
            {{"internal_instrument_id", "ID1"}, {"internal_symbol", "SYM1"}, {"source_identifier", "s1"}, {"source_symbol", "A"}},
            {{"internal_instrument_id", "ID1"}, {"internal_symbol", "SYM1"}, {"source_identifier", "s1"}, {"source_symbol", "A"}}
        }}
    };
    InstrumentMapper m1;
    auto r1 = m1.load_from_json(dup);
    EXPECT_FALSE(r1.ok());
    EXPECT_EQ(r1.error().code, "MAPPING_DUPLICATE_ENTRY");

    const nlohmann::json conflict = {
        {"mappings", {
            {{"internal_instrument_id", "ID1"}, {"internal_symbol", "SYM1"}, {"source_identifier", "s1"}, {"source_symbol", "A"}},
            {{"internal_instrument_id", "ID2"}, {"internal_symbol", "SYM2"}, {"source_identifier", "s1"}, {"source_symbol", "A"}}
        }}
    };
    InstrumentMapper m2;
    auto r2 = m2.load_from_json(conflict);
    EXPECT_FALSE(r2.ok());
    EXPECT_EQ(r2.error().code, "MAPPING_CONFLICTING_SOURCE");
}

TEST(InstrumentMapperTest, SafeReloadPreservesExistingOnFailure) {
    fs::path tmp = fs::temp_directory_path() / "lob_mapper_reload_test.json";
    {
        std::ofstream ofs(tmp);
        ofs << R"({"version":"1.0","mappings":[{"internal_instrument_id":"ID1","internal_symbol":"SYM1","source_identifier":"s1","source_symbol":"A"}]})";
    }
    InstrumentMapper mapper;
    ASSERT_TRUE(mapper.load_from_file(tmp.string()).ok());
    EXPECT_EQ(mapper.config_version(), "1.0");

    {
        std::ofstream ofs(tmp);
        ofs << "{ bad json";
    }
    auto reload_fail = mapper.reload_from_file(tmp.string());
    EXPECT_FALSE(reload_fail.ok());
    EXPECT_EQ(mapper.config_version(), "1.0");
    EXPECT_EQ(mapper.mapping_count(), 1u);

    fs::remove(tmp);
}

} // namespace
