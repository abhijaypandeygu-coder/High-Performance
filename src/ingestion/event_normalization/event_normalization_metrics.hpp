#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include <nlohmann/json.hpp>

#include "ingestion/event_normalization/event_types.hpp"
#include "ingestion/event_normalization/normalized_event.hpp"

namespace lob::ingestion::event_normalization {

struct LatencyStats {
    std::uint64_t sample_count{0};
    std::uint64_t min_ns{0};
    std::uint64_t max_ns{0};
    double mean_ns{0.0};
    std::uint64_t p50_ns{0};
    std::uint64_t p95_ns{0};
    std::uint64_t p99_ns{0};
};

struct EventNormalizationCounters {
    std::uint64_t total_records{0};
    std::uint64_t normalized_ok{0};
    std::uint64_t normalized_with_warnings{0};
    std::uint64_t failed_records{0};
    std::uint64_t upstream_rejected_records{0};
    std::uint64_t total_warnings{0};

    // Event type counts
    std::uint64_t add_order_count{0};
    std::uint64_t cancel_order_count{0};
    std::uint64_t modify_order_count{0};
    std::uint64_t trade_count{0};
    std::uint64_t depth_snapshot_count{0};
    std::uint64_t unknown_event_type_count{0};

    // Domain failure counts
    std::uint64_t mapping_profile_failures{0};
    std::uint64_t event_type_failures{0};
    std::uint64_t instrument_resolution_failures{0};
    std::uint64_t unknown_instrument_count{0};
    std::uint64_t ambiguous_instrument_count{0};
    std::uint64_t expired_instrument_count{0};
    std::uint64_t side_normalization_failures{0};
    std::uint64_t price_normalization_failures{0};
    std::uint64_t price_off_tick_grid_count{0};
    std::uint64_t price_overflow_count{0};
    std::uint64_t quantity_conversion_failures{0};
    std::uint64_t quantity_off_lot_grid_count{0};
    std::uint64_t quantity_overflow_count{0};
    std::uint64_t payload_mapping_failures{0};
    std::uint64_t invariant_validation_failures{0};

    std::unordered_map<std::string, std::uint64_t> error_code_counts;
};

struct EventNormalizationMetricsSnapshot {
    EventNormalizationCounters global;
    std::unordered_map<std::string, EventNormalizationCounters> by_source;
    std::unordered_map<std::string, EventNormalizationCounters> by_instrument;
    std::unordered_map<std::string, EventNormalizationCounters> by_event_type;
    LatencyStats latency;
};

class EventNormalizationMetrics {
public:
    explicit EventNormalizationMetrics(std::size_t latency_window_capacity = 4096);

    void record_result(
        const NormalizationResult& result,
        const std::string& source_id,
        const std::string& instrument_id_hint,
        CanonicalEventType event_type_hint,
        std::uint64_t latency_ns);

    void record_upstream_rejection(
        const std::string& source_id,
        const std::string& instrument_id_hint,
        std::uint64_t latency_ns);

    [[nodiscard]] EventNormalizationMetricsSnapshot snapshot() const;
    [[nodiscard]] std::optional<EventNormalizationCounters> for_source(
        const std::string& source_id) const;
    [[nodiscard]] std::optional<EventNormalizationCounters> for_instrument(
        const std::string& instrument_id) const;
    [[nodiscard]] std::optional<EventNormalizationCounters> for_event_type(
        CanonicalEventType event_type) const;

    [[nodiscard]] nlohmann::json to_json() const;
    void reset();

private:
    static void apply_result_to_counters(
        EventNormalizationCounters& counters,
        const NormalizationResult& result,
        CanonicalEventType resolved_type);

    static nlohmann::json counters_to_json(const EventNormalizationCounters& c);

    void record_latency_ns(std::uint64_t latency_ns) noexcept;
    [[nodiscard]] LatencyStats compute_latency_stats() const;

    EventNormalizationCounters global_;
    std::unordered_map<std::string, EventNormalizationCounters> by_source_;
    std::unordered_map<std::string, EventNormalizationCounters> by_instrument_;
    std::unordered_map<std::string, EventNormalizationCounters> by_event_type_;

    std::size_t latency_capacity_{4096};
    std::vector<std::uint64_t> latency_ring_;
    std::size_t latency_write_idx_{0};
    std::uint64_t latency_total_samples_{0};
    std::uint64_t latency_min_ns_{0};
    std::uint64_t latency_max_ns_{0};
    double latency_sum_ns_{0.0};
};

} // namespace lob::ingestion::event_normalization
