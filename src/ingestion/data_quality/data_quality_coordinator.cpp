#include "ingestion/data_quality/data_quality_coordinator.hpp"

namespace lob::ingestion::data_quality {

void DataQualityCoordinator::begin_run(std::string run_id,
                                       std::vector<std::string> configured_sources,
                                       std::vector<std::string> configured_instruments,
                                       const nlohmann::json& raw_config,
                                       std::string instrument_metadata_version,
                                       FeedDepthCapability depth_cap) {
    config_manifest_ = ConfigurationSnapshotManager::create_snapshot(
        raw_config, std::move(instrument_metadata_version));
    run_tracker_.start_run(
        std::move(run_id),
        configured_sources,
        config_manifest_.configuration_fingerprint);
    coverage_analyzer_.set_configured_scope(
        std::move(configured_sources),
        std::move(configured_instruments),
        {},
        depth_cap);
}

void DataQualityCoordinator::observe_validation(const validation::ValidationReport& val_report) {
    const bool accepted = val_report.is_valid();
    count_agg_.record_stage_outcome(PipelineStage::SchemaValidation, accepted, !accepted);
    if (!accepted) {
        count_agg_.record_final_outcome(
            val_report.source_id, val_report.instrument_id, val_report.canonical_action_name, false);
        for (const auto& err : val_report.errors) {
            rejection_builder_.add_rejection(RejectionDetail{
                "rej_" + val_report.record_id,
                val_report.record_id,
                run_tracker_.metadata().ingestion_run_id,
                val_report.source_id,
                val_report.instrument_id,
                PipelineStage::SchemaValidation,
                RejectionCategory::SchemaRejection,
                err.error_code,
                err.message,
                val_report.validation_timestamp_ns,
                std::nullopt
            });
        }
    }
}

void DataQualityCoordinator::observe_timestamp(const timestamps::NormalizedTimestampSet& ts_set) {
    count_agg_.record_stage_outcome(
        PipelineStage::TimestampNormalization, ts_set.diagnostics.valid, !ts_set.diagnostics.valid);
    ts_builder_.add_timestamp_result(ts_set);
}

void DataQualityCoordinator::observe_sequence(const std::string& source_id,
                                              const std::string& source_record_id,
                                              const sequence_integrity::SequenceIntegrityEventResult& seq_res) {
    const bool rejected = (seq_res.final_disposition == sequence_integrity::SequenceDisposition::Quarantine ||
                           seq_res.final_disposition == sequence_integrity::SequenceDisposition::Exclude);
    count_agg_.record_stage_outcome(PipelineStage::SequenceIntegrity, !rejected, rejected);
    dup_builder_.add_sequence_result(source_id, source_record_id, seq_res);
}

void DataQualityCoordinator::observe_normalization(const event_normalization::NormalizationResult& norm_res,
                                                   const timestamps::NormalizedTimestampSet& ts_set) {
    const bool ok = norm_res.ok() && norm_res.event.has_value();
    count_agg_.record_stage_outcome(PipelineStage::EventNormalization, ok, !ok);

    if (ok) {
        const auto& ev = *norm_res.event;
        count_agg_.record_final_outcome(
            ev.source.source_id,
            ev.instrument_id,
            event_normalization::to_string(ev.event_type),
            true);
        coverage_analyzer_.observe_event(ev, ts_set);
    } else {
        count_agg_.record_final_outcome(ts_set.source_id, "", "", false);
        for (const auto& err : norm_res.errors) {
            rejection_builder_.add_rejection(RejectionDetail{
                "rej_norm_" + ts_set.record_id,
                ts_set.record_id,
                run_tracker_.metadata().ingestion_run_id,
                ts_set.source_id,
                "",
                PipelineStage::EventNormalization,
                RejectionCategory::EventMappingRejection,
                event_normalization::to_string(err.code),
                err.message,
                ts_set.ingestion_timestamp.epoch_nanoseconds.value_or(0),
                std::nullopt
            });
        }
    }
}

DatasetManifest DataQualityCoordinator::finalize_run(
    std::string dataset_id,
    std::string dataset_name,
    std::string storage_location,
    const sequence_integrity::SequenceIntegrityReportBundle& seq_bundle,
    std::vector<FileIntegrityMetadata> files) {
    const auto counts = count_agg_.build_summary();
    const auto rejections = rejection_builder_.build(counts.total_received);
    const auto gaps = SequenceGapReportBuilder::build(run_tracker_.metadata().ingestion_run_id, seq_bundle);
    const auto dups = dup_builder_.build(counts.total_received);
    const auto ts_rep = ts_builder_.build();
    const auto cov = coverage_analyzer_.build();
    const auto assess = DataQualityAssessmentEngine::assess(
        counts, rejections, gaps, dups, ts_rep, cov, config_manifest_.configuration_fingerprint);

    const RunStatus rstatus = (assess.classification == DatasetQualityClassification::High)
        ? RunStatus::Completed
        : RunStatus::CompletedWithWarnings;
    run_tracker_.complete_run(rstatus);

    return DatasetManifestGenerator::generate(
        std::move(dataset_id),
        std::move(dataset_name),
        std::move(storage_location),
        run_tracker_.metadata(),
        counts,
        gaps,
        dups,
        ts_rep,
        cov,
        config_manifest_,
        assess,
        std::move(files));
}

} // namespace lob::ingestion::data_quality
