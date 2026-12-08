#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <unordered_map>
#include <vector>

#include <nlohmann/json.hpp>

#include "ingestion/sequence_integrity/sequence_types.hpp"

namespace lob::ingestion::sequence_integrity {

struct LatencyStats {
    std::uint64_t sample_count{0};
    std::uint64_t min_ns{0};
    std::uint64_t max_ns{0};
    double mean_ns{0.0};
    std::uint64_t p50_ns{0};
    std::uint64_t p95_ns{0};
    std::uint64_t p99_ns{0};
};

struct SequenceIntegrityMetricsSnapshot {
    // Overall
    std::uint64_t total_records{0};
    std::uint64_t scope_resolution_failures{0};

    // Parsing
    std::uint64_t parsed_ok{0};
    std::uint64_t parsed_missing{0};
    std::uint64_t parsed_malformed{0};
    std::uint64_t parsed_overflow{0};
    std::uint64_t parsed_negative{0};
    std::uint64_t parsed_fractional{0};
    std::uint64_t parsed_empty{0};
    std::uint64_t parsed_synthetic{0};

    // Duplicates
    std::uint64_t exact_duplicates{0};
    std::uint64_t conflicting_duplicates{0};
    std::uint64_t potential_duplicates{0};

    // Gaps
    std::uint64_t gaps_detected{0};
    std::uint64_t single_missing_gaps{0};
    std::uint64_t burst_missing_gaps{0};
    std::uint64_t large_gaps{0};
    std::uint64_t catastrophic_gaps{0};
    std::uint64_t total_missing_sequences{0};
    std::uint64_t wraparounds_detected{0};
    std::uint64_t session_resets_applied{0};

    // Ordering
    std::uint64_t in_order_events{0};
    std::uint64_t out_of_order_events{0};
    std::uint64_t late_arrival_events{0};
    std::uint64_t timestamp_regressions{0};

    // Continuity
    std::uint64_t continuity_transitions{0};

    // Recovery & Intervals
    std::uint64_t recovery_markers_recorded{0};
    std::uint64_t verified_recoveries{0};
    std::uint64_t unverified_recoveries{0};
    std::uint64_t intervals_opened{0};
    std::uint64_t intervals_recovered{0};
    std::uint64_t intervals_closed_without_recovery{0};

    // Dispositions
    std::uint64_t disposition_accept{0};
    std::uint64_t disposition_accept_and_flag{0};
    std::uint64_t disposition_quarantine{0};
    std::uint64_t disposition_exclude{0};

    // Bounded-memory runtime latency
    LatencyStats latency;
};

class SequenceIntegrityMetrics {
public:
    explicit SequenceIntegrityMetrics(std::size_t latency_window_capacity = 4096);

    void record_parse_status(SequenceParseStatus status) noexcept;
    void record_scope_resolution_failure() noexcept;
    void record_duplicate(DuplicateClassification classification) noexcept;
    void record_gap(const SequenceGap& gap) noexcept;
    void record_wraparound() noexcept;
    void record_session_reset() noexcept;
    void record_ordering(OrderingClassification classification, bool timestamp_regressed) noexcept;
    void record_continuity_transition() noexcept;
    void record_recovery_marker(bool verified) noexcept;
    void record_interval_opened() noexcept;
    void record_interval_recovered(std::uint64_t count = 1) noexcept;
    void record_interval_closed_without_recovery(std::uint64_t count = 1) noexcept;
    void record_disposition(SequenceDisposition disposition) noexcept;
    void record_processing_latency_ns(std::uint64_t latency_ns) noexcept;

    [[nodiscard]] SequenceIntegrityMetricsSnapshot snapshot() const;
    [[nodiscard]] nlohmann::json to_json() const;

    void reset();

private:
    [[nodiscard]] LatencyStats compute_latency_stats() const;

    SequenceIntegrityMetricsSnapshot counts_;
    std::size_t latency_capacity_{4096};
    std::vector<std::uint64_t> latency_ring_;
    std::size_t latency_write_idx_{0};
    std::uint64_t latency_total_samples_{0};
    std::uint64_t latency_min_ns_{0};
    std::uint64_t latency_max_ns_{0};
    double latency_sum_ns_{0.0};
};

} // namespace lob::ingestion::sequence_integrity
