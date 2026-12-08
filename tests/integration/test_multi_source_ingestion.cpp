#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>

#include "ingestion/sources/config/source_config.hpp"
#include "ingestion/sources/csv/csv_source.hpp"
#include "ingestion/sources/mapping/instrument_mapper.hpp"
#include "ingestion/sources/providers/mock_provider.hpp"
#include "ingestion/sources/registry/source_registry.hpp"
#include "ingestion/sources/synthetic/synthetic_source.hpp"

namespace {

using namespace lob::ingestion::sources;
namespace fs = std::filesystem;

void register_default_factories(SourceRegistry& registry) {
    registry.register_factory(SourceType::Csv, [](const SourceConfig&) {
        return std::make_unique<CsvSource>();
    });
    registry.register_factory(SourceType::Synthetic, [](const SourceConfig&) {
        return std::make_unique<SyntheticSource>();
    });
    registry.register_factory(SourceType::ExternalProvider, [](const SourceConfig&) {
        auto prov = std::make_unique<MockProviderAdapter>();
        prov->set_total_events(25);
        return prov;
    });
}

TEST(MultiSourceIntegrationTest, RegistersInitializesAndRunsMultipleSourcesInPriorityOrder) {
    fs::path tmp_dir = fs::temp_directory_path() / "lob_multi_source_test";
    fs::remove_all(tmp_dir);
    fs::create_directories(tmp_dir);

    const fs::path csv_path = tmp_dir / "events.csv";
    {
        std::ofstream ofs(csv_path);
        ofs << "timestamp,symbol,price,quantity,side,event_type\n"
            << "1000,RELIANCE.NS,2450.00,10,BUY,ADD\n"
            << "2000,RELIANCE.NS,2450.50,20,SELL,ADD\n";
    }

    const nlohmann::json j = {
        {"sources", {
            {
                {"source_id", "synth_01"},
                {"type", "synthetic"},
                {"enabled", true},
                {"priority", 20},
                {"batch_size", 50},
                {"synthetic", {{"seed", 7}, {"event_count", 15}, {"instrument", "RELIANCE"}}}
            },
            {
                {"source_id", "disabled_01"},
                {"type", "synthetic"},
                {"enabled", false},
                {"priority", 1},
                {"batch_size", 50}
            },
            {
                {"source_id", "csv_01"},
                {"type", "csv"},
                {"enabled", true},
                {"priority", 5},
                {"path", csv_path.string()},
                {"batch_size", 10}
            },
            {
                {"source_id", "prov_01"},
                {"type", "provider"},
                {"enabled", true},
                {"priority", 30},
                {"batch_size", 50},
                {"instruments", {"RELIANCE"}}
            }
        }}
    };

    auto cfg_res = SourceConfigLoader::load_from_json(j);
    ASSERT_TRUE(cfg_res.ok());

    SourceRegistry registry;
    register_default_factories(registry);
    ASSERT_TRUE(registry.register_from_config(cfg_res.value()).ok());
    EXPECT_FALSE(registry.has_source("disabled_01"));
    EXPECT_TRUE(registry.has_source("csv_01"));
    EXPECT_TRUE(registry.has_source("synth_01"));
    EXPECT_TRUE(registry.has_source("prov_01"));

    ASSERT_TRUE(registry.initialize_all().ok());

    std::vector<std::string> source_order;
    std::size_t total_records = 0;
    ASSERT_TRUE(registry.run_sequential([&](const std::string& src_id, const ReadBatchResult& batch) {
        for (const auto& rec : batch.records) {
            EXPECT_EQ(rec.source_id, src_id);
            if (source_order.empty() || source_order.back() != src_id) {
                source_order.push_back(src_id);
            }
            ++total_records;
        }
        return true;
    }).ok());

    EXPECT_EQ(total_records, 2u + 15u + 25u);
    ASSERT_EQ(source_order.size(), 3u);
    EXPECT_EQ(source_order[0], "csv_01");
    EXPECT_EQ(source_order[1], "synth_01");
    EXPECT_EQ(source_order[2], "prov_01");

    auto csv_metrics = registry.metrics("csv_01");
    ASSERT_TRUE(csv_metrics.ok());
    EXPECT_EQ(csv_metrics.value().total_records_read, 2u);

    ASSERT_TRUE(registry.close_all().ok());
    fs::remove_all(tmp_dir);
}

TEST(MultiSourceIntegrationTest, IsolatesSourceFailureUnderQuarantinePolicy) {
    const nlohmann::json j = {
        {"sources", {
            {
                {"source_id", "bad_csv"},
                {"type", "csv"},
                {"enabled", true},
                {"priority", 1},
                {"path", "./nonexistent_dir/missing.csv"},
                {"batch_size", 10},
                {"error_policy", "quarantine_and_continue"}
            },
            {
                {"source_id", "good_synth"},
                {"type", "synthetic"},
                {"enabled", true},
                {"priority", 2},
                {"batch_size", 10},
                {"synthetic", {{"seed", 1}, {"event_count", 10}}}
            }
        }}
    };

    auto cfg_res = SourceConfigLoader::load_from_json(j);
    ASSERT_TRUE(cfg_res.ok());

    SourceRegistry registry;
    register_default_factories(registry);
    ASSERT_TRUE(registry.register_from_config(cfg_res.value()).ok());
    ASSERT_TRUE(registry.initialize_all().ok());

    EXPECT_FALSE(registry.session_errors().empty());
    EXPECT_EQ(registry.status("bad_csv").value().state, SourceState::Failed);
    EXPECT_EQ(registry.status("good_synth").value().state, SourceState::Initialized);

    std::size_t count = 0;
    ASSERT_TRUE(registry.run_sequential([&](const std::string& id, const ReadBatchResult& batch) {
        EXPECT_EQ(id, "good_synth");
        count += batch.records.size();
        return true;
    }).ok());
    EXPECT_EQ(count, 10u);
}

} // namespace
