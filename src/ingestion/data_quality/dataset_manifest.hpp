#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "ingestion/data_quality/configuration_manifest.hpp"
#include "ingestion/data_quality/duplicate_event_report.hpp"
#include "ingestion/data_quality/ingestion_run_metadata.hpp"
#include "ingestion/data_quality/quality_assessment.hpp"
#include "ingestion/data_quality/record_count_summary.hpp"
#include "ingestion/data_quality/rejection_report.hpp"
#include "ingestion/data_quality/sequence_gap_report.hpp"
#include "ingestion/data_quality/source_coverage_report.hpp"
#include "ingestion/data_quality/timestamp_anomaly_report.hpp"

namespace lob::ingestion::data_quality {

struct FileIntegrityMetadata {
    std::string file_name;
    std::string file_format;
    std::uint64_t file_size_bytes{0};
    std::uint64_t record_count{0};
    std::string sha256_checksum;
};

struct DatasetManifest {
    std::string manifest_schema_version{"1.0"};
    std::string dataset_id;
    std::string dataset_name{"market_data_normalized"};
    std::string dataset_version{"1.0.0"};
    std::string format{"parquet"};
    std::string storage_location;
    std::int64_t created_at_ns{0};

    IngestionRunMetadata run_metadata;
    RecordCountSummary record_counts;
    SequenceGapReport sequence_gaps;
    DuplicateEventReport duplicates;
    TimestampAnomalyReport timestamp_anomalies;
    SourceCoverageReport coverage;
    IngestionConfigurationManifest configuration;
    QualityAssessmentReport quality_assessment;
    std::vector<FileIntegrityMetadata> files;
    std::vector<std::string> lineage{"M01.01", "M01.02", "M01.03", "M01.04", "M01.05", "M01.06"};
};

class DatasetManifestGenerator {
public:
    static FileIntegrityMetadata compute_file_integrity(const std::string& file_path,
                                                        std::string format,
                                                        std::uint64_t record_count);

    static DatasetManifest generate(std::string dataset_id,
                                    std::string dataset_name,
                                    std::string storage_location,
                                    const IngestionRunMetadata& run_meta,
                                    const RecordCountSummary& counts,
                                    const SequenceGapReport& gaps,
                                    const DuplicateEventReport& duplicates,
                                    const TimestampAnomalyReport& timestamps,
                                    const SourceCoverageReport& coverage,
                                    const IngestionConfigurationManifest& config,
                                    const QualityAssessmentReport& assessment,
                                    std::vector<FileIntegrityMetadata> files = {});
};

} // namespace lob::ingestion::data_quality
