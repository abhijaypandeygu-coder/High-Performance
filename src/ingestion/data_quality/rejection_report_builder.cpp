#include "ingestion/data_quality/rejection_report.hpp"

namespace lob::ingestion::data_quality {

void RejectionReportBuilder::add_rejection(const RejectionDetail& detail) {
    total_diagnostic_errors_++;

    const std::string record_key = detail.source_id + "::" + detail.source_record_id;
    const bool is_new_record = unique_rejected_records_.insert(record_key).second;

    if (is_new_record) {
        by_stage_[to_string(detail.stage)]++;
        by_category_[to_string(detail.category)]++;
        if (!detail.source_id.empty()) {
            by_source_[detail.source_id]++;
        }
        if (!detail.instrument_id.empty()) {
            by_instrument_[detail.instrument_id]++;
        }
    }

    details_.push_back(detail);
}

RejectionReport RejectionReportBuilder::build(std::uint64_t total_records_received) const {
    RejectionReport rep;
    rep.total_rejected_records = unique_rejected_records_.size();
    rep.total_diagnostic_errors = total_diagnostic_errors_;
    if (total_records_received > 0) {
        rep.rejection_rate_pct =
            (static_cast<double>(rep.total_rejected_records) / static_cast<double>(total_records_received)) * 100.0;
    }
    rep.rejected_by_stage = by_stage_;
    rep.rejected_by_category = by_category_;
    rep.rejected_by_source = by_source_;
    rep.rejected_by_instrument = by_instrument_;
    rep.details = details_;
    return rep;
}

} // namespace lob::ingestion::data_quality
