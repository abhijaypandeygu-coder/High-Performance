#include "ingestion/data_quality/duplicate_event_report.hpp"

namespace lob::ingestion::data_quality {

void DuplicateEventReportBuilder::add_sequence_result(
    const std::string& source_id,
    const std::string& source_record_id,
    const sequence_integrity::SequenceIntegrityEventResult& res) {
    using DC = sequence_integrity::DuplicateClassification;
    if (res.duplicate.classification == DC::None) {
        return;
    }

    if (res.duplicate.classification == DC::ExactDuplicate) {
        exact_count_++;
    } else if (res.duplicate.classification == DC::ConflictingDuplicate) {
        conflicting_count_++;
    } else if (res.duplicate.classification == DC::PotentialDuplicate) {
        potential_count_++;
    }

    const std::string scope_id = res.scope.has_value() ? res.scope->canonical_id() : std::string{};
    if (!scope_id.empty()) {
        by_scope_[scope_id]++;
    }

    DuplicateEventDetail d;
    d.duplicate_id = "dup_" + std::to_string(details_.size() + 1);
    d.source_record_id = source_record_id;
    d.source_id = source_id;
    d.scope_id = scope_id;
    d.sequence_number = res.parsed_sequence.value.value_or(0);
    d.event_fingerprint = res.payload_fingerprint;
    d.classification = res.duplicate.classification;
    d.disposition = res.final_disposition;
    details_.push_back(std::move(d));
}

DuplicateEventReport DuplicateEventReportBuilder::build(std::uint64_t total_records_received) const {
    DuplicateEventReport rep;
    rep.exact_duplicate_count = exact_count_;
    rep.conflicting_duplicate_count = conflicting_count_;
    rep.potential_duplicate_count = potential_count_;
    rep.total_duplicate_records = exact_count_ + conflicting_count_ + potential_count_;
    if (total_records_received > 0) {
        rep.duplicate_rate_pct =
            (static_cast<double>(rep.total_duplicate_records) / static_cast<double>(total_records_received)) * 100.0;
    }
    rep.duplicates_by_scope = by_scope_;
    rep.duplicate_details = details_;
    return rep;
}

} // namespace lob::ingestion::data_quality
