#include <gtest/gtest.h>

#include <filesystem>

#include "ingestion/data_quality/configuration_manifest.hpp"
#include "ingestion/data_quality/quality_assessment.hpp"
#include "ingestion/data_quality/record_count_summary.hpp"
#include "ingestion/data_quality/rejection_report.hpp"
#include "ingestion/data_quality/report_persistence_manager.hpp"
#include "ingestion/data_quality/sha256.hpp"

namespace {

using namespace lob::ingestion::data_quality;
namespace fs = std::filesystem;

TEST(DataQualityUnitTest, RecordCountReconciliationAndSingleRecordMultiError) {
    RecordCountAggregator agg;
    agg.record_stage_outcome(PipelineStage::SchemaValidation, true, false);
    agg.record_final_outcome("src1", "AAPL", "ADD_ORDER", true);
    agg.record_stage_outcome(PipelineStage::SchemaValidation, false, true);
    agg.record_final_outcome("src1", "AAPL", "ADD_ORDER", false);

    const auto summary = agg.build_summary();
    EXPECT_EQ(summary.total_received, 2u);
    EXPECT_EQ(summary.total_accepted, 1u);
    EXPECT_EQ(summary.total_rejected, 1u);
    EXPECT_DOUBLE_EQ(summary.acceptance_rate_pct, 50.0);
    EXPECT_TRUE(summary.stage_counters.at("schema_validation").reconciles());

    RejectionReportBuilder rbuilder;
    rbuilder.add_rejection(RejectionDetail{
        "r1", "rec_1", "run_1", "src1", "AAPL",
        PipelineStage::SchemaValidation, RejectionCategory::SchemaRejection,
        "ERR_1", "msg 1", 100, std::nullopt
    });
    rbuilder.add_rejection(RejectionDetail{
        "r2", "rec_1", "run_1", "src1", "AAPL",
        PipelineStage::SchemaValidation, RejectionCategory::PriceConversionRejection,
        "ERR_2", "msg 2", 100, std::nullopt
    });
    const auto rrep = rbuilder.build(2);
    EXPECT_EQ(rrep.total_rejected_records, 1u);
    EXPECT_EQ(rrep.total_diagnostic_errors, 2u);
}

TEST(DataQualityUnitTest, ConfigFingerprintIsKeyOrderIndependentAndRedactsSecrets) {
    const nlohmann::json j1 = {
        {"b", 2},
        {"a", 1},
        {"api_key", "TOP_SECRET_KEY"},
        {"nested", {{"password", "12345"}, {"enabled", true}}}
    };
    const nlohmann::json j2 = {
        {"nested", {{"enabled", true}, {"password", "DIFFERENT_SECRET"}}},
        {"a", 1},
        {"b", 2},
        {"api_key", "OTHER_SECRET"}
    };

    const auto m1 = ConfigurationSnapshotManager::create_snapshot(j1);
    const auto m2 = ConfigurationSnapshotManager::create_snapshot(j2);
    EXPECT_EQ(m1.configuration_fingerprint.size(), 64u);
    EXPECT_EQ(m1.configuration_fingerprint, m2.configuration_fingerprint);
    EXPECT_EQ(m1.effective_configuration["api_key"], "[REDACTED]");
    EXPECT_EQ(m1.effective_configuration["nested"]["password"], "[REDACTED]");
}

TEST(DataQualityUnitTest, QualityAssessmentDoesNotMaskCriticalFailureAndPersistsReports) {
    RecordCountSummary counts;
    counts.total_received = 100;
    counts.total_accepted = 100;

    RejectionReport rej;
    SequenceGapReport gaps;
    gaps.quality_level = SequenceQualityLevel::Critical;
    DuplicateEventReport dups;
    TimestampAnomalyReport ts;
    SourceCoverageReport cov;
    cov.coverage_status = CoverageStatus::CompleteObserved;

    const auto qa = DataQualityAssessmentEngine::assess(
        counts, rej, gaps, dups, ts, cov, "sha256_abc");
    EXPECT_EQ(qa.classification, DatasetQualityClassification::Unsuitable);

    const fs::path out_dir = fs::temp_directory_path() / "lob_dq_unit_reports";
    fs::remove_all(out_dir);

    DatasetManifest manifest;
    manifest.dataset_id = "ds_1";
    manifest.record_counts = counts;
    manifest.sequence_gaps = gaps;
    manifest.quality_assessment = qa;
    manifest.configuration.configuration_fingerprint = "sha256_abc";

    ASSERT_TRUE(ReportPersistenceManager::write_all_reports(out_dir.string(), manifest, rej).ok());
    EXPECT_TRUE(fs::exists(out_dir / "dataset_manifest.json"));
    EXPECT_TRUE(fs::exists(out_dir / "overall_quality_report.json"));
    EXPECT_TRUE(fs::exists(out_dir / "record_counts.json"));

    fs::remove_all(out_dir);
}

} // namespace
