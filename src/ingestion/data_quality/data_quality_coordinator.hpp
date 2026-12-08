#pragma once

#include <string>
#include <vector>

#include "ingestion/data_quality/configuration_manifest.hpp"
#include "ingestion/data_quality/dataset_manifest.hpp"
#include "ingestion/data_quality/duplicate_event_report.hpp"
#include "ingestion/data_quality/ingestion_run_metadata.hpp"
#include "ingestion/data_quality/quality_assessment.hpp"
#include "ingestion/data_quality/record_count_summary.hpp"
#include "ingestion/data_quality/rejection_report.hpp"
#include "ingestion/data_quality/report_persistence_manager.hpp"
#include "ingestion/data_quality/sequence_gap_report.hpp"
#include "ingestion/data_quality/source_coverage_report.hpp"
#include "ingestion/data_quality/timestamp_anomaly_report.hpp"
#include "ingestion/event_normalization/normalized_event.hpp"
#include "ingestion/sequence_integrity/sequence_integrity_coordinator.hpp"
#include "ingestion/timestamps/engine/timestamp_result.hpp"
#include "ingestion/validation/engine/validation_report.hpp"

namespace lob::ingestion::data_quality {

class DataQualityCoordinator {
public:
    void begin_run(std::string run_id,
                   std::vector<std::string> configured_sources,
                   std::vector<std::string> configured_instruments,
                   const nlohmann::json& raw_config,
                   std::string instrument_metadata_version = "1.0",
                   FeedDepthCapability depth_cap = FeedDepthCapability::Unknown);

    void observe_validation(const validation::ValidationReport& val_report);
    void observe_timestamp(const timestamps::NormalizedTimestampSet& ts_set);
    void observe_sequence(const std::string& source_id,
                          const std::string& source_record_id,
                          const sequence_integrity::SequenceIntegrityEventResult& seq_res);
    void observe_normalization(const event_normalization::NormalizationResult& norm_res,
                               const timestamps::NormalizedTimestampSet& ts_set);

    DatasetManifest finalize_run(
        std::string dataset_id,
        std::string dataset_name,
        std::string storage_location,
        const sequence_integrity::SequenceIntegrityReportBundle& seq_bundle,
        std::vector<FileIntegrityMetadata> files = {});

    [[nodiscard]] const RejectionReportBuilder& rejection_builder() const noexcept { return rejection_builder_; }

private:
    IngestionRunTracker run_tracker_;
    RecordCountAggregator count_agg_;
    RejectionReportBuilder rejection_builder_;
    DuplicateEventReportBuilder dup_builder_;
    TimestampAnomalyReportBuilder ts_builder_;
    SourceCoverageAnalyzer coverage_analyzer_;
    IngestionConfigurationManifest config_manifest_;
};

} // namespace lob::ingestion::data_quality
