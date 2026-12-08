#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "ingestion/data_quality/ingestion_run_metadata.hpp"

namespace lob::ingestion::data_quality {

enum class RejectionCategory {
    SchemaRejection,
    TimestampRejection,
    SequencePolicyRejection,
    InstrumentMappingRejection,
    EventMappingRejection,
    PriceConversionRejection,
    QuantityConversionRejection,
    SnapshotValidationRejection,
    ConfigurationRejection,
    OtherRejection
};

inline std::string to_string(RejectionCategory cat) {
    switch (cat) {
        case RejectionCategory::SchemaRejection: return "schema_rejection";
        case RejectionCategory::TimestampRejection: return "timestamp_rejection";
        case RejectionCategory::SequencePolicyRejection: return "sequence_policy_rejection";
        case RejectionCategory::InstrumentMappingRejection: return "instrument_mapping_rejection";
        case RejectionCategory::EventMappingRejection: return "event_mapping_rejection";
        case RejectionCategory::PriceConversionRejection: return "price_conversion_rejection";
        case RejectionCategory::QuantityConversionRejection: return "quantity_conversion_rejection";
        case RejectionCategory::SnapshotValidationRejection: return "snapshot_validation_rejection";
        case RejectionCategory::ConfigurationRejection: return "configuration_rejection";
        case RejectionCategory::OtherRejection: return "other_rejection";
    }
    return "other_rejection";
}

struct RejectionDetail {
    std::string rejection_id;
    std::string source_record_id;
    std::string ingestion_run_id;
    std::string source_id;
    std::string instrument_id;
    PipelineStage stage{PipelineStage::SchemaValidation};
    RejectionCategory category{RejectionCategory::OtherRejection};
    std::string error_code;
    std::string error_message;
    std::int64_t detection_timestamp_ns{0};
    std::optional<std::string> quarantine_reference;
};

struct RejectionReport {
    std::uint64_t total_rejected_records{0};
    std::uint64_t total_diagnostic_errors{0};
    double rejection_rate_pct{0.0};

    std::unordered_map<std::string, std::uint64_t> rejected_by_stage;
    std::unordered_map<std::string, std::uint64_t> rejected_by_category;
    std::unordered_map<std::string, std::uint64_t> rejected_by_source;
    std::unordered_map<std::string, std::uint64_t> rejected_by_instrument;
    std::vector<RejectionDetail> details;
};

class RejectionReportBuilder {
public:
    void add_rejection(const RejectionDetail& detail);
    [[nodiscard]] RejectionReport build(std::uint64_t total_records_received) const;

private:
    std::unordered_set<std::string> unique_rejected_records_;
    std::uint64_t total_diagnostic_errors_{0};
    std::unordered_map<std::string, std::uint64_t> by_stage_;
    std::unordered_map<std::string, std::uint64_t> by_category_;
    std::unordered_map<std::string, std::uint64_t> by_source_;
    std::unordered_map<std::string, std::uint64_t> by_instrument_;
    std::vector<RejectionDetail> details_;
};

} // namespace lob::ingestion::data_quality
