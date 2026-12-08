#include "ingestion/data_quality/report_persistence_manager.hpp"

#include <filesystem>
#include <fstream>
#include <nlohmann/json.hpp>

namespace lob::ingestion::data_quality {

namespace {

namespace fs = std::filesystem;

sources::Result<void> write_json_atomic(const fs::path& target, const nlohmann::json& j) {
    const fs::path tmp = target.string() + ".tmp";
    std::ofstream ofs(tmp, std::ios::out | std::ios::trunc | std::ios::binary);
    if (!ofs.is_open()) {
        return sources::Result<void>::failure(sources::SourceError{
            "DQ_REPORT_OPEN_FAILED",
            sources::ErrorCategory::FileAccess,
            sources::ErrorSeverity::FatalSource,
            "",
            target.string(),
            std::nullopt,
            std::nullopt,
            "Failed to open report file for writing: " + target.string()
        });
    }
    const std::string text = j.dump(2);
    ofs.write(text.data(), static_cast<std::streamsize>(text.size()));
    ofs.flush();
    if (!ofs.good()) {
        return sources::Result<void>::failure(sources::SourceError{
            "DQ_REPORT_WRITE_FAILED",
            sources::ErrorCategory::FileAccess,
            sources::ErrorSeverity::FatalSource,
            "",
            target.string(),
            std::nullopt,
            std::nullopt,
            "Failed writing report file: " + target.string()
        });
    }
    ofs.close();

    std::error_code ec;
    fs::rename(tmp, target, ec);
    if (ec) {
        fs::remove(target, ec);
        fs::rename(tmp, target, ec);
        if (ec) {
            return sources::Result<void>::failure(sources::SourceError{
                "DQ_REPORT_RENAME_FAILED",
                sources::ErrorCategory::FileAccess,
                sources::ErrorSeverity::FatalSource,
                "",
                target.string(),
                std::nullopt,
                std::nullopt,
                "Failed atomic rename for report: " + ec.message()
            });
        }
    }
    return sources::Result<void>::success();
}

} // namespace

sources::Result<void> ReportPersistenceManager::write_all_reports(
    const std::string& output_dir,
    const DatasetManifest& manifest,
    const RejectionReport& rejections) {
    std::error_code ec;
    fs::create_directories(output_dir, ec);
    if (ec) {
        return sources::Result<void>::failure(sources::SourceError{
            "DQ_DIR_CREATE_FAILED",
            sources::ErrorCategory::FileAccess,
            sources::ErrorSeverity::FatalSource,
            "",
            output_dir,
            std::nullopt,
            std::nullopt,
            "Failed to create report directory: " + ec.message()
        });
    }

    const fs::path dir(output_dir);

    const nlohmann::json rc_json = {
        {"total_received", manifest.record_counts.total_received},
        {"total_accepted", manifest.record_counts.total_accepted},
        {"total_rejected", manifest.record_counts.total_rejected},
        {"acceptance_rate_pct", manifest.record_counts.acceptance_rate_pct},
        {"rejection_rate_pct", manifest.record_counts.rejection_rate_pct},
        {"accepted_by_source", manifest.record_counts.accepted_by_source},
        {"accepted_by_instrument", manifest.record_counts.accepted_by_instrument},
        {"accepted_by_event_type", manifest.record_counts.accepted_by_event_type}
    };
    auto r = write_json_atomic(dir / "record_counts.json", rc_json);
    if (!r.ok()) return r;

    const nlohmann::json rej_json = {
        {"total_rejected_records", rejections.total_rejected_records},
        {"total_diagnostic_errors", rejections.total_diagnostic_errors},
        {"rejection_rate_pct", rejections.rejection_rate_pct},
        {"rejected_by_stage", rejections.rejected_by_stage},
        {"rejected_by_category", rejections.rejected_by_category},
        {"rejected_by_source", rejections.rejected_by_source}
    };
    r = write_json_atomic(dir / "rejection_report.json", rej_json);
    if (!r.ok()) return r;

    const nlohmann::json gap_json = {
        {"total_gaps", manifest.sequence_gaps.total_gaps},
        {"total_missing_sequences", manifest.sequence_gaps.total_missing_sequences},
        {"maximum_gap_size", manifest.sequence_gaps.maximum_gap_size},
        {"average_gap_size", manifest.sequence_gaps.average_gap_size},
        {"open_gaps", manifest.sequence_gaps.open_gaps},
        {"recovered_gaps", manifest.sequence_gaps.recovered_gaps},
        {"unresolved_gaps", manifest.sequence_gaps.unresolved_gaps},
        {"quality_level", to_string(manifest.sequence_gaps.quality_level)}
    };
    r = write_json_atomic(dir / "sequence_gap_report.json", gap_json);
    if (!r.ok()) return r;

    const nlohmann::json dup_json = {
        {"exact_duplicate_count", manifest.duplicates.exact_duplicate_count},
        {"conflicting_duplicate_count", manifest.duplicates.conflicting_duplicate_count},
        {"potential_duplicate_count", manifest.duplicates.potential_duplicate_count},
        {"total_duplicate_records", manifest.duplicates.total_duplicate_records},
        {"duplicate_rate_pct", manifest.duplicates.duplicate_rate_pct}
    };
    r = write_json_atomic(dir / "duplicate_event_report.json", dup_json);
    if (!r.ok()) return r;

    const nlohmann::json ts_json = {
        {"total_records", manifest.timestamp_anomalies.total_records},
        {"exchange_available_count", manifest.timestamp_anomalies.exchange_available_count},
        {"receive_available_count", manifest.timestamp_anomalies.receive_available_count},
        {"ingestion_available_count", manifest.timestamp_anomalies.ingestion_available_count},
        {"total_anomaly_count", manifest.timestamp_anomalies.total_anomaly_count},
        {"timestamp_regression_count", manifest.timestamp_anomalies.timestamp_regression_count}
    };
    r = write_json_atomic(dir / "timestamp_anomaly_report.json", ts_json);
    if (!r.ok()) return r;

    const nlohmann::json cov_json = {
        {"configured_sources", manifest.coverage.configured_sources},
        {"observed_sources", manifest.coverage.observed_sources},
        {"configured_instruments", manifest.coverage.configured_instruments},
        {"observed_instruments", manifest.coverage.observed_instruments},
        {"source_availability_pct", manifest.coverage.source_availability_pct},
        {"instrument_coverage_pct", manifest.coverage.instrument_coverage_pct},
        {"event_type_counts", manifest.coverage.event_type_counts},
        {"depth_capability", to_string(manifest.coverage.depth_capability)},
        {"coverage_status", to_string(manifest.coverage.coverage_status)}
    };
    r = write_json_atomic(dir / "source_coverage_report.json", cov_json);
    if (!r.ok()) return r;

    const nlohmann::json cfg_json = {
        {"configuration_schema_version", manifest.configuration.configuration_schema_version},
        {"configuration_fingerprint", manifest.configuration.configuration_fingerprint},
        {"instrument_metadata_version", manifest.configuration.instrument_metadata_version},
        {"effective_configuration", manifest.configuration.effective_configuration},
        {"environment", {
            {"application_version", manifest.configuration.environment.application_version},
            {"cpp_standard", manifest.configuration.environment.cpp_standard},
            {"compiler", manifest.configuration.environment.compiler},
            {"operating_system", manifest.configuration.environment.operating_system}
        }}
    };
    r = write_json_atomic(dir / "ingestion_configuration.json", cfg_json);
    if (!r.ok()) return r;

    nlohmann::json dims = nlohmann::json::array();
    for (const auto& d : manifest.quality_assessment.dimensions) {
        dims.push_back({{"dimension", d.dimension}, {"status", to_string(d.status)}, {"reason", d.reason}});
    }
    const nlohmann::json qual_json = {
        {"classification", to_string(manifest.quality_assessment.classification)},
        {"dimensions", dims}
    };
    r = write_json_atomic(dir / "overall_quality_report.json", qual_json);
    if (!r.ok()) return r;

    nlohmann::json files_j = nlohmann::json::array();
    for (const auto& f : manifest.files) {
        files_j.push_back({
            {"file_name", f.file_name},
            {"file_format", f.file_format},
            {"file_size_bytes", f.file_size_bytes},
            {"record_count", f.record_count},
            {"sha256_checksum", f.sha256_checksum}
        });
    }

    const nlohmann::json manifest_json = {
        {"manifest_schema_version", manifest.manifest_schema_version},
        {"dataset", {
            {"dataset_id", manifest.dataset_id},
            {"dataset_name", manifest.dataset_name},
            {"dataset_version", manifest.dataset_version},
            {"created_at_ns", manifest.created_at_ns},
            {"format", manifest.format},
            {"storage_location", manifest.storage_location}
        }},
        {"ingestion", {
            {"ingestion_run_id", manifest.run_metadata.ingestion_run_id},
            {"configuration_fingerprint", manifest.configuration.configuration_fingerprint},
            {"application_version", manifest.run_metadata.application_version},
            {"run_status", to_string(manifest.run_metadata.run_status)}
        }},
        {"statistics", rc_json},
        {"quality", qual_json},
        {"coverage", cov_json},
        {"files", files_j},
        {"lineage", manifest.lineage}
    };
    return write_json_atomic(dir / "dataset_manifest.json", manifest_json);
}

} // namespace lob::ingestion::data_quality
