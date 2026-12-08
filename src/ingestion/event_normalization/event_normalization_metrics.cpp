#include "ingestion/event_normalization/event_normalization_metrics.hpp"

#include <algorithm>
#include <cmath>

namespace lob::ingestion::event_normalization {

EventNormalizationMetrics::EventNormalizationMetrics(std::size_t latency_window_capacity)
    : latency_capacity_(latency_window_capacity == 0 ? 1 : latency_window_capacity) {
    latency_ring_.reserve(latency_capacity_);
}

void EventNormalizationMetrics::apply_result_to_counters(
    EventNormalizationCounters& counters,
    const NormalizationResult& result,
    CanonicalEventType resolved_type) {
    ++counters.total_records;
    counters.total_warnings += static_cast<std::uint64_t>(result.warnings.size());

    if (result.status == NormalizationStatus::Normalized) {
        ++counters.normalized_ok;
    } else if (result.status == NormalizationStatus::Warning) {
        ++counters.normalized_ok;
        ++counters.normalized_with_warnings;
    } else {
        ++counters.failed_records;
    }

    switch (resolved_type) {
        case CanonicalEventType::AddOrder:
            ++counters.add_order_count;
            break;
        case CanonicalEventType::CancelOrder:
            ++counters.cancel_order_count;
            break;
        case CanonicalEventType::ModifyOrder:
            ++counters.modify_order_count;
            break;
        case CanonicalEventType::Trade:
            ++counters.trade_count;
            break;
        case CanonicalEventType::DepthSnapshot:
            ++counters.depth_snapshot_count;
            break;
        case CanonicalEventType::Unknown:
            ++counters.unknown_event_type_count;
            break;
    }

    for (const auto& err : result.errors) {
        ++counters.error_code_counts[to_string(err.code)];
        switch (err.code) {
            case NormalizationErrorCode::MISSING_MAPPING_PROFILE:
            case NormalizationErrorCode::INVALID_MAPPING_PROFILE:
                ++counters.mapping_profile_failures;
                break;

            case NormalizationErrorCode::UNKNOWN_EVENT_TYPE:
            case NormalizationErrorCode::AMBIGUOUS_EVENT_TYPE:
            case NormalizationErrorCode::UNSUPPORTED_EVENT_TYPE:
            case NormalizationErrorCode::MISSING_EVENT_TYPE:
                ++counters.event_type_failures;
                break;

            case NormalizationErrorCode::UNKNOWN_INSTRUMENT:
                ++counters.instrument_resolution_failures;
                ++counters.unknown_instrument_count;
                break;
            case NormalizationErrorCode::AMBIGUOUS_INSTRUMENT:
                ++counters.instrument_resolution_failures;
                ++counters.ambiguous_instrument_count;
                break;
            case NormalizationErrorCode::EXPIRED_INSTRUMENT:
                ++counters.instrument_resolution_failures;
                ++counters.expired_instrument_count;
                break;
            case NormalizationErrorCode::MISSING_INSTRUMENT_METADATA:
            case NormalizationErrorCode::METADATA_VERSION_UNAVAILABLE:
                ++counters.instrument_resolution_failures;
                break;

            case NormalizationErrorCode::INVALID_SIDE:
            case NormalizationErrorCode::MISSING_SIDE:
            case NormalizationErrorCode::AMBIGUOUS_SIDE:
            case NormalizationErrorCode::INVALID_AGGRESSOR_SIDE:
                ++counters.side_normalization_failures;
                break;

            case NormalizationErrorCode::PRICE_OFF_TICK_GRID:
                ++counters.price_normalization_failures;
                ++counters.price_off_tick_grid_count;
                break;
            case NormalizationErrorCode::PRICE_OVERFLOW:
            case NormalizationErrorCode::TICK_CONVERSION_OVERFLOW:
                ++counters.price_normalization_failures;
                ++counters.price_overflow_count;
                break;
            case NormalizationErrorCode::INVALID_PRICE:
            case NormalizationErrorCode::MISSING_PRICE:
            case NormalizationErrorCode::NON_FINITE_PRICE:
            case NormalizationErrorCode::NEGATIVE_PRICE_PROHIBITED:
            case NormalizationErrorCode::PRICE_PRECISION_EXCEEDED:
            case NormalizationErrorCode::INVALID_TICK_SIZE:
                ++counters.price_normalization_failures;
                break;

            case NormalizationErrorCode::QUANTITY_OFF_LOT_GRID:
                ++counters.quantity_conversion_failures;
                ++counters.quantity_off_lot_grid_count;
                break;
            case NormalizationErrorCode::QUANTITY_OVERFLOW:
                ++counters.quantity_conversion_failures;
                ++counters.quantity_overflow_count;
                break;
            case NormalizationErrorCode::INVALID_QUANTITY:
            case NormalizationErrorCode::MISSING_QUANTITY:
            case NormalizationErrorCode::NEGATIVE_QUANTITY:
            case NormalizationErrorCode::ZERO_QUANTITY_PROHIBITED:
            case NormalizationErrorCode::FRACTIONAL_QUANTITY_PROHIBITED:
            case NormalizationErrorCode::INVALID_LOT_SIZE:
            case NormalizationErrorCode::QUANTITY_BELOW_MINIMUM:
            case NormalizationErrorCode::QUANTITY_PRECISION_LOSS:
                ++counters.quantity_conversion_failures;
                break;

            case NormalizationErrorCode::MISSING_ORDER_ID:
            case NormalizationErrorCode::AGGREGATE_EVENT_REJECTED:
            case NormalizationErrorCode::INVALID_CANCELLATION_SEMANTICS:
            case NormalizationErrorCode::INVALID_MODIFICATION_PAYLOAD:
            case NormalizationErrorCode::INVALID_TRADE_CONDITION:
            case NormalizationErrorCode::INVALID_SNAPSHOT_LEVEL:
            case NormalizationErrorCode::DUPLICATE_SNAPSHOT_LEVEL:
            case NormalizationErrorCode::EMPTY_SNAPSHOT:
            case NormalizationErrorCode::MISSING_REQUIRED_FIELD:
            case NormalizationErrorCode::INVALID_TIMESTAMP:
                ++counters.payload_mapping_failures;
                break;

            case NormalizationErrorCode::INVARIANT_VIOLATION:
                ++counters.invariant_validation_failures;
                break;

            case NormalizationErrorCode::None:
                break;
        }
    }
}

void EventNormalizationMetrics::record_result(
    const NormalizationResult& result,
    const std::string& source_id,
    const std::string& instrument_id_hint,
    CanonicalEventType event_type_hint,
    std::uint64_t latency_ns) {
    const CanonicalEventType resolved_type =
        result.event.has_value() ? result.event->event_type : event_type_hint;
    const std::string resolved_instrument =
        (result.event.has_value() && !result.event->instrument_id.empty())
            ? result.event->instrument_id
            : (instrument_id_hint.empty() ? "UNKNOWN" : instrument_id_hint);
    const std::string resolved_source = source_id.empty() ? "UNKNOWN" : source_id;
    const std::string event_type_key = to_string(resolved_type);

    apply_result_to_counters(global_, result, resolved_type);
    apply_result_to_counters(by_source_[resolved_source], result, resolved_type);
    apply_result_to_counters(by_instrument_[resolved_instrument], result, resolved_type);
    apply_result_to_counters(by_event_type_[event_type_key], result, resolved_type);

    record_latency_ns(latency_ns);
}

void EventNormalizationMetrics::record_upstream_rejection(
    const std::string& source_id,
    const std::string& instrument_id_hint,
    std::uint64_t latency_ns) {
    const std::string resolved_source = source_id.empty() ? "UNKNOWN" : source_id;
    const std::string resolved_instrument =
        instrument_id_hint.empty() ? "UNKNOWN" : instrument_id_hint;

    auto bump = [](EventNormalizationCounters& c) {
        ++c.total_records;
        ++c.failed_records;
        ++c.upstream_rejected_records;
        ++c.unknown_event_type_count;
    };

    bump(global_);
    bump(by_source_[resolved_source]);
    bump(by_instrument_[resolved_instrument]);
    bump(by_event_type_[to_string(CanonicalEventType::Unknown)]);

    record_latency_ns(latency_ns);
}

void EventNormalizationMetrics::record_latency_ns(std::uint64_t latency_ns) noexcept {
    if (latency_total_samples_ == 0) {
        latency_min_ns_ = latency_ns;
        latency_max_ns_ = latency_ns;
    } else {
        if (latency_ns < latency_min_ns_) {
            latency_min_ns_ = latency_ns;
        }
        if (latency_ns > latency_max_ns_) {
            latency_max_ns_ = latency_ns;
        }
    }
    ++latency_total_samples_;
    latency_sum_ns_ += static_cast<double>(latency_ns);

    if (latency_ring_.size() < latency_capacity_) {
        latency_ring_.push_back(latency_ns);
    } else {
        latency_ring_[latency_write_idx_] = latency_ns;
        latency_write_idx_ = (latency_write_idx_ + 1) % latency_capacity_;
    }
}

LatencyStats EventNormalizationMetrics::compute_latency_stats() const {
    LatencyStats stats;
    stats.sample_count = latency_total_samples_;
    if (latency_total_samples_ == 0 || latency_ring_.empty()) {
        return stats;
    }

    stats.min_ns = latency_min_ns_;
    stats.max_ns = latency_max_ns_;
    stats.mean_ns = latency_sum_ns_ / static_cast<double>(latency_total_samples_);

    std::vector<std::uint64_t> sorted = latency_ring_;
    std::sort(sorted.begin(), sorted.end());

    auto percentile = [&sorted](double p) -> std::uint64_t {
        if (sorted.empty()) {
            return 0;
        }
        const double idx = p * static_cast<double>(sorted.size() - 1);
        const auto pos = static_cast<std::size_t>(std::llround(idx));
        return sorted[std::min(pos, sorted.size() - 1)];
    };

    stats.p50_ns = percentile(0.50);
    stats.p95_ns = percentile(0.95);
    stats.p99_ns = percentile(0.99);
    return stats;
}

EventNormalizationMetricsSnapshot EventNormalizationMetrics::snapshot() const {
    EventNormalizationMetricsSnapshot snap;
    snap.global = global_;
    snap.by_source = by_source_;
    snap.by_instrument = by_instrument_;
    snap.by_event_type = by_event_type_;
    snap.latency = compute_latency_stats();
    return snap;
}

std::optional<EventNormalizationCounters> EventNormalizationMetrics::for_source(
    const std::string& source_id) const {
    const auto it = by_source_.find(source_id);
    if (it == by_source_.end()) {
        return std::nullopt;
    }
    return it->second;
}

std::optional<EventNormalizationCounters> EventNormalizationMetrics::for_instrument(
    const std::string& instrument_id) const {
    const auto it = by_instrument_.find(instrument_id);
    if (it == by_instrument_.end()) {
        return std::nullopt;
    }
    return it->second;
}

std::optional<EventNormalizationCounters> EventNormalizationMetrics::for_event_type(
    CanonicalEventType event_type) const {
    const auto it = by_event_type_.find(to_string(event_type));
    if (it == by_event_type_.end()) {
        return std::nullopt;
    }
    return it->second;
}

nlohmann::json EventNormalizationMetrics::counters_to_json(const EventNormalizationCounters& c) {
    return nlohmann::json{
        {"total_records", c.total_records},
        {"normalized_ok", c.normalized_ok},
        {"normalized_with_warnings", c.normalized_with_warnings},
        {"failed_records", c.failed_records},
        {"upstream_rejected_records", c.upstream_rejected_records},
        {"total_warnings", c.total_warnings},
        {"event_types", {
            {"AddOrder", c.add_order_count},
            {"CancelOrder", c.cancel_order_count},
            {"ModifyOrder", c.modify_order_count},
            {"Trade", c.trade_count},
            {"DepthSnapshot", c.depth_snapshot_count},
            {"Unknown", c.unknown_event_type_count}
        }},
        {"failures", {
            {"mapping_profile", c.mapping_profile_failures},
            {"event_type", c.event_type_failures},
            {"instrument_resolution", c.instrument_resolution_failures},
            {"unknown_instrument", c.unknown_instrument_count},
            {"ambiguous_instrument", c.ambiguous_instrument_count},
            {"expired_instrument", c.expired_instrument_count},
            {"side_normalization", c.side_normalization_failures},
            {"price_normalization", c.price_normalization_failures},
            {"price_off_tick_grid", c.price_off_tick_grid_count},
            {"price_overflow", c.price_overflow_count},
            {"quantity_conversion", c.quantity_conversion_failures},
            {"quantity_off_lot_grid", c.quantity_off_lot_grid_count},
            {"quantity_overflow", c.quantity_overflow_count},
            {"payload_mapping", c.payload_mapping_failures},
            {"invariant_validation", c.invariant_validation_failures}
        }},
        {"error_code_counts", c.error_code_counts}
    };
}

nlohmann::json EventNormalizationMetrics::to_json() const {
    const auto snap = snapshot();
    nlohmann::json by_source_j = nlohmann::json::object();
    for (const auto& [k, v] : snap.by_source) {
        by_source_j[k] = counters_to_json(v);
    }
    nlohmann::json by_instrument_j = nlohmann::json::object();
    for (const auto& [k, v] : snap.by_instrument) {
        by_instrument_j[k] = counters_to_json(v);
    }
    nlohmann::json by_event_type_j = nlohmann::json::object();
    for (const auto& [k, v] : snap.by_event_type) {
        by_event_type_j[k] = counters_to_json(v);
    }

    return nlohmann::json{
        {"global", counters_to_json(snap.global)},
        {"by_source", by_source_j},
        {"by_instrument", by_instrument_j},
        {"by_event_type", by_event_type_j},
        {"latency", {
            {"sample_count", snap.latency.sample_count},
            {"min_ns", snap.latency.min_ns},
            {"max_ns", snap.latency.max_ns},
            {"mean_ns", snap.latency.mean_ns},
            {"p50_ns", snap.latency.p50_ns},
            {"p95_ns", snap.latency.p95_ns},
            {"p99_ns", snap.latency.p99_ns}
        }}
    };
}

void EventNormalizationMetrics::reset() {
    global_ = {};
    by_source_.clear();
    by_instrument_.clear();
    by_event_type_.clear();
    latency_ring_.clear();
    latency_write_idx_ = 0;
    latency_total_samples_ = 0;
    latency_min_ns_ = 0;
    latency_max_ns_ = 0;
    latency_sum_ns_ = 0.0;
}

} // namespace lob::ingestion::event_normalization
