#include "ingestion/data_quality/record_count_summary.hpp"

namespace lob::ingestion::data_quality {

void RecordCountAggregator::record_stage_outcome(PipelineStage stage,
                                                 bool accepted,
                                                 bool rejected,
                                                 bool pending) {
    auto& sc = stage_counters_[to_string(stage)];
    sc.input_count++;
    if (accepted) {
        sc.accepted_count++;
    } else if (rejected) {
        sc.rejected_count++;
    } else if (pending) {
        sc.pending_count++;
    }
}

void RecordCountAggregator::record_final_outcome(const std::string& source_id,
                                                 const std::string& instrument_id,
                                                 const std::string& event_type,
                                                 bool accepted,
                                                 bool is_retry) {
    processing_attempts_++;
    if (!is_retry) {
        total_received_++;
    }

    auto& final_sc = stage_counters_[to_string(PipelineStage::FinalDataset)];
    final_sc.input_count++;

    if (accepted) {
        total_accepted_++;
        final_sc.accepted_count++;
        if (!source_id.empty()) accepted_by_source_[source_id]++;
        if (!instrument_id.empty()) accepted_by_instrument_[instrument_id]++;
        if (!event_type.empty()) accepted_by_event_type_[event_type]++;
    } else {
        total_rejected_++;
        final_sc.rejected_count++;
    }
}

RecordCountSummary RecordCountAggregator::build_summary() const {
    RecordCountSummary s;
    s.total_received = total_received_;
    s.total_accepted = total_accepted_;
    s.total_rejected = total_rejected_;
    s.total_pending = total_pending_;
    s.processing_attempts = processing_attempts_;

    if (total_received_ > 0) {
        s.acceptance_rate_pct = (static_cast<double>(total_accepted_) / static_cast<double>(total_received_)) * 100.0;
        s.rejection_rate_pct = (static_cast<double>(total_rejected_) / static_cast<double>(total_received_)) * 100.0;
    }

    s.stage_counters = stage_counters_;
    s.accepted_by_source = accepted_by_source_;
    s.accepted_by_instrument = accepted_by_instrument_;
    s.accepted_by_event_type = accepted_by_event_type_;
    return s;
}

} // namespace lob::ingestion::data_quality
