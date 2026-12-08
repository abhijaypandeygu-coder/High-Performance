#include "ingestion/data_quality/sequence_gap_report.hpp"

#include <algorithm>

namespace lob::ingestion::data_quality {

SequenceGapReport SequenceGapReportBuilder::build(
    const std::string& run_id,
    const sequence_integrity::SequenceIntegrityReportBundle& bundle) {
    SequenceGapReport rep;
    rep.total_gaps = bundle.gaps.size();
    rep.incomplete_interval_count = bundle.intervals.size();

    bool has_critical = false;
    bool has_unknown = bundle.continuity_summaries.empty();

    for (const auto& g : bundle.gaps) {
        rep.total_missing_sequences += g.missing_count;
        rep.maximum_gap_size = std::max(rep.maximum_gap_size, g.missing_count);
        rep.gaps_by_scope[g.scope_id]++;

        if (g.status == sequence_integrity::GapStatus::Open) {
            rep.open_gaps++;
        } else if (g.status == sequence_integrity::GapStatus::Recovered) {
            rep.recovered_gaps++;
        } else {
            rep.unresolved_gaps++;
        }

        if (g.severity == sequence_integrity::GapSeverity::Critical) {
            has_critical = true;
        }

        SequenceGapDetail d;
        d.gap_id = g.gap_id;
        d.ingestion_run_id = run_id;
        d.scope_id = g.scope_id;
        d.missing_start = g.expected_start_sequence;
        d.missing_end = g.observed_sequence > 0 ? (g.observed_sequence - 1) : g.expected_start_sequence;
        d.missing_count = g.missing_count;
        d.severity = g.severity;
        d.status = g.status;
        d.detected_at_timestamp_ns = g.detected_at_timestamp_ns;
        rep.gap_details.push_back(std::move(d));
    }

    if (rep.total_gaps > 0) {
        rep.average_gap_size =
            static_cast<double>(rep.total_missing_sequences) / static_cast<double>(rep.total_gaps);
    }

    if (has_critical) {
        rep.quality_level = SequenceQualityLevel::Critical;
    } else if (rep.open_gaps > 0 || rep.unresolved_gaps > 0) {
        rep.quality_level = SequenceQualityLevel::Degraded;
    } else if (rep.total_gaps > 0) {
        rep.quality_level = SequenceQualityLevel::Warning;
    } else if (has_unknown) {
        rep.quality_level = SequenceQualityLevel::Unknown;
    } else {
        rep.quality_level = SequenceQualityLevel::Clean;
    }

    return rep;
}

} // namespace lob::ingestion::data_quality
