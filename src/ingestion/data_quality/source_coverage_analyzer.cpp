#include "ingestion/data_quality/source_coverage_report.hpp"

#include <algorithm>
#include <variant>

namespace lob::ingestion::data_quality {

void SourceCoverageAnalyzer::update_range(TimeRange& range, std::optional<std::int64_t> ts) {
    if (!ts.has_value()) return;
    range.start_ns = range.start_ns.has_value() ? std::min(*range.start_ns, *ts) : *ts;
    range.end_ns = range.end_ns.has_value() ? std::max(*range.end_ns, *ts) : *ts;
}

void SourceCoverageAnalyzer::set_configured_scope(std::vector<std::string> sources,
                                                  std::vector<std::string> instruments,
                                                  TimeRange requested_range,
                                                  FeedDepthCapability depth_cap) {
    configured_sources_ = std::move(sources);
    configured_instruments_ = std::move(instruments);
    requested_range_ = requested_range;
    depth_cap_ = depth_cap;
}

void SourceCoverageAnalyzer::observe_event(const event_normalization::NormalizedMarketEvent& ev,
                                           const timestamps::NormalizedTimestampSet& ts) {
    if (!ev.source.source_id.empty()) {
        observed_sources_.insert(ev.source.source_id);
    }
    if (!ev.instrument_id.empty()) {
        observed_instruments_.insert(ev.instrument_id);
    }

    event_type_counts_[event_normalization::to_string(ev.event_type)]++;

    if (ts.exchange_timestamp.valid) {
        update_range(exchange_range_, ts.exchange_timestamp.epoch_nanoseconds);
    }
    if (ts.receive_timestamp.valid) {
        update_range(receive_range_, ts.receive_timestamp.epoch_nanoseconds);
    }
    if (ts.ingestion_timestamp.valid) {
        update_range(ingestion_range_, ts.ingestion_timestamp.epoch_nanoseconds);
    }

    if (const auto* snap = std::get_if<event_normalization::DepthSnapshotEvent>(&ev.payload)) {
        const std::uint32_t d = static_cast<std::uint32_t>(
            std::max(snap->bids.size(), snap->asks.size()));
        max_observed_depth_ = std::max(max_observed_depth_, d);
    }
}

SourceCoverageReport SourceCoverageAnalyzer::build() const {
    SourceCoverageReport rep;
    rep.configured_sources = configured_sources_;
    rep.observed_sources.assign(observed_sources_.begin(), observed_sources_.end());
    std::sort(rep.observed_sources.begin(), rep.observed_sources.end());

    rep.configured_instruments = configured_instruments_;
    rep.observed_instruments.assign(observed_instruments_.begin(), observed_instruments_.end());
    std::sort(rep.observed_instruments.begin(), rep.observed_instruments.end());

    if (!configured_sources_.empty()) {
        rep.source_availability_pct =
            (static_cast<double>(observed_sources_.size()) / static_cast<double>(configured_sources_.size())) * 100.0;
    }
    if (!configured_instruments_.empty()) {
        rep.instrument_coverage_pct =
            (static_cast<double>(observed_instruments_.size()) / static_cast<double>(configured_instruments_.size())) * 100.0;
    }

    rep.requested_time_range = requested_range_;
    rep.observed_exchange_range = exchange_range_;
    rep.observed_receive_range = receive_range_;
    rep.observed_ingestion_range = ingestion_range_;
    rep.event_type_counts = event_type_counts_;
    rep.depth_capability = depth_cap_;
    rep.max_observed_depth = max_observed_depth_;

    if (observed_sources_.empty() && observed_instruments_.empty()) {
        rep.coverage_status = CoverageStatus::Unknown;
    } else if (!configured_instruments_.empty() && observed_instruments_.size() < configured_instruments_.size()) {
        rep.coverage_status = CoverageStatus::PartialObserved;
    } else if (!configured_sources_.empty() && observed_sources_.size() < configured_sources_.size()) {
        rep.coverage_status = CoverageStatus::PartialObserved;
    } else {
        rep.coverage_status = CoverageStatus::CompleteObserved;
    }
    return rep;
}

} // namespace lob::ingestion::data_quality
