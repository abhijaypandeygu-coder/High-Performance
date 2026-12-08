#include "replay/dispatch/event_processing_metrics.hpp"

#include <algorithm>

namespace lob::replay::dispatch {

namespace {

std::string canonical_event_type_name(
    lob::ingestion::event_normalization::CanonicalEventType type) {
    using lob::ingestion::event_normalization::CanonicalEventType;
    switch (type) {
        case CanonicalEventType::AddOrder:
            return "AddOrder";
        case CanonicalEventType::CancelOrder:
            return "CancelOrder";
        case CanonicalEventType::ModifyOrder:
            return "ModifyOrder";
        case CanonicalEventType::Trade:
            return "Trade";
        case CanonicalEventType::DepthSnapshot:
            return "DepthSnapshot";
        case CanonicalEventType::Unknown:
            return "Unknown";
    }
    return "Unknown";
}

} // namespace

void EventProcessingMetrics::record_received() noexcept {
    ++total_received_;
}

void EventProcessingMetrics::record_dispatched() noexcept {
    ++total_dispatched_;
}

void EventProcessingMetrics::record_succeeded() noexcept {
    ++total_succeeded_;
}

void EventProcessingMetrics::record_failed() noexcept {
    ++total_failed_;
}

void EventProcessingMetrics::record_quarantined() noexcept {
    ++total_quarantined_;
}

void EventProcessingMetrics::record_unhandled() noexcept {
    ++total_unhandled_;
}

void EventProcessingMetrics::record_back_pressure() noexcept {
    ++back_pressure_events_;
}

void EventProcessingMetrics::record_event_type(
    lob::ingestion::event_normalization::CanonicalEventType event_type) {
    ++counts_by_event_type_[canonical_event_type_name(event_type)];
}

void EventProcessingMetrics::record_handler_invocation(const std::string& handler_id,
                                                       bool /*ok*/,
                                                       std::uint64_t /*duration_ns*/) {
    ++counts_by_handler_[handler_id];
}

void EventProcessingMetrics::record_dispatch_duration_ns(std::uint64_t duration_ns) noexcept {
    total_dispatch_time_ns_ += duration_ns;
    max_dispatch_time_ns_ = std::max(max_dispatch_time_ns_, duration_ns);
    ++duration_samples_;
}

DispatchMetricsSnapshot EventProcessingMetrics::snapshot() const {
    DispatchMetricsSnapshot snap;
    snap.total_received = total_received_;
    snap.total_dispatched = total_dispatched_;
    snap.total_succeeded = total_succeeded_;
    snap.total_failed = total_failed_;
    snap.total_quarantined = total_quarantined_;
    snap.total_unhandled = total_unhandled_;
    snap.back_pressure_events = back_pressure_events_;
    snap.counts_by_event_type = counts_by_event_type_;
    snap.counts_by_handler = counts_by_handler_;
    snap.total_dispatch_time_ns = total_dispatch_time_ns_;
    snap.max_dispatch_time_ns = max_dispatch_time_ns_;
    if (duration_samples_ > 0) {
        snap.avg_dispatch_time_ns =
            static_cast<double>(total_dispatch_time_ns_) / static_cast<double>(duration_samples_);
    } else {
        snap.avg_dispatch_time_ns = 0.0;
    }
    return snap;
}

void EventProcessingMetrics::reset() {
    total_received_ = 0;
    total_dispatched_ = 0;
    total_succeeded_ = 0;
    total_failed_ = 0;
    total_quarantined_ = 0;
    total_unhandled_ = 0;
    back_pressure_events_ = 0;
    counts_by_event_type_.clear();
    counts_by_handler_.clear();
    total_dispatch_time_ns_ = 0;
    max_dispatch_time_ns_ = 0;
    duration_samples_ = 0;
}

} // namespace lob::replay::dispatch
