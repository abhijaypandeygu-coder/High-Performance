#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "ingestion/sequence_integrity/sequence_scope.hpp"
#include "ingestion/sequence_integrity/sequence_types.hpp"

namespace lob::ingestion::sequence_integrity {

struct TimestampDomainSnapshot {
    std::optional<std::int64_t> exchange_timestamp_ns;
    std::optional<std::int64_t> receive_timestamp_ns;
    std::optional<std::int64_t> ingestion_timestamp_ns;

    static TimestampDomainSnapshot from_observation(const SequenceObservation& obs) noexcept {
        return TimestampDomainSnapshot{
            obs.exchange_timestamp_ns,
            obs.receive_timestamp_ns,
            obs.ingestion_timestamp_ns
        };
    }
};

struct IntervalTimestampDomains {
    std::optional<std::int64_t> exchange_start_ns;
    std::optional<std::int64_t> exchange_end_ns;
    std::optional<std::int64_t> receive_start_ns;
    std::optional<std::int64_t> receive_end_ns;
    std::optional<std::int64_t> ingestion_start_ns;
    std::optional<std::int64_t> ingestion_end_ns;

    // Each domain computes its own duration strictly from its own start/end boundaries.
    // Returns std::nullopt if either boundary is absent or if end < start.
    // Never mixes domains and never fabricates missing boundaries.
    [[nodiscard]] std::optional<std::int64_t> exchange_duration_ns() const noexcept {
        if (!exchange_start_ns.has_value() || !exchange_end_ns.has_value()) {
            return std::nullopt;
        }
        if (*exchange_end_ns < *exchange_start_ns) {
            return std::nullopt;
        }
        return *exchange_end_ns - *exchange_start_ns;
    }

    [[nodiscard]] std::optional<std::int64_t> receive_duration_ns() const noexcept {
        if (!receive_start_ns.has_value() || !receive_end_ns.has_value()) {
            return std::nullopt;
        }
        if (*receive_end_ns < *receive_start_ns) {
            return std::nullopt;
        }
        return *receive_end_ns - *receive_start_ns;
    }

    [[nodiscard]] std::optional<std::int64_t> ingestion_duration_ns() const noexcept {
        if (!ingestion_start_ns.has_value() || !ingestion_end_ns.has_value()) {
            return std::nullopt;
        }
        if (*ingestion_end_ns < *ingestion_start_ns) {
            return std::nullopt;
        }
        return *ingestion_end_ns - *ingestion_start_ns;
    }
};

struct TrackedIncompleteInterval {
    IncompleteEventInterval interval;
    IntervalTimestampDomains timestamps;
};

struct IncompleteIntervalTrackerConfig {
    std::size_t max_open_intervals_per_scope{256};
    std::size_t max_total_open_intervals{4096};
    bool merge_adjacent_or_overlapping{true};
};

class IncompleteIntervalTracker {
public:
    explicit IncompleteIntervalTracker(IncompleteIntervalTrackerConfig config = {});

    [[nodiscard]] const IncompleteIntervalTrackerConfig& config() const noexcept {
        return config_;
    }

    // Open (or merge into an existing open) interval from a detected SequenceGap.
    TrackedIncompleteInterval open_from_gap(
        const SequenceScopeKey& scope,
        const SequenceGap& gap,
        const TimestampDomainSnapshot& timestamps = {});

    // Open (or merge into an existing open) interval for [start_sequence, end_sequence] inclusive.
    TrackedIncompleteInterval open_interval(
        const SequenceScopeKey& scope,
        std::uint64_t start_sequence,
        std::uint64_t end_sequence,
        const std::string& related_gap_id = {},
        const TimestampDomainSnapshot& timestamps = {},
        const std::string& notes = {});

    // Record partial recovery progress on an open/partially-recovered interval.
    std::optional<TrackedIncompleteInterval> record_partial_recovery(
        const std::string& interval_id,
        std::uint64_t newly_recovered_count,
        const TimestampDomainSnapshot& timestamps = {},
        const std::string& notes = {});

    // Close an interval as Recovered.
    std::optional<TrackedIncompleteInterval> close_as_recovered(
        const std::string& interval_id,
        const TimestampDomainSnapshot& timestamps = {},
        const std::string& notes = {});

    // Close an interval as Unresolved.
    std::optional<TrackedIncompleteInterval> close_as_unresolved(
        const std::string& interval_id,
        const TimestampDomainSnapshot& timestamps = {},
        const std::string& notes = {});

    // Close all open/partially-recovered intervals associated with a specific gap_id.
    std::size_t close_by_gap_id(
        const std::string& gap_id,
        IntervalStatus final_status,
        const TimestampDomainSnapshot& timestamps = {},
        const std::string& notes = {});

    // End-of-run handler: marks all Open / PartiallyRecovered intervals as ClosedWithoutRecovery.
    // Never fabricates end timestamps for domains absent from `timestamps`.
    std::size_t close_all_open_without_recovery(
        const TimestampDomainSnapshot& timestamps = {},
        const std::string& notes = "closed at end of run without recovery");

    [[nodiscard]] std::optional<TrackedIncompleteInterval> get_interval(
        const std::string& interval_id) const;

    [[nodiscard]] std::vector<TrackedIncompleteInterval> open_intervals(
        const SequenceScopeKey& scope) const;
    [[nodiscard]] std::vector<TrackedIncompleteInterval> all_open_intervals() const;

    [[nodiscard]] std::vector<TrackedIncompleteInterval> closed_intervals(
        const SequenceScopeKey& scope) const;
    [[nodiscard]] std::vector<TrackedIncompleteInterval> all_closed_intervals() const;

    [[nodiscard]] std::vector<TrackedIncompleteInterval> all_intervals() const;

    [[nodiscard]] std::size_t open_count() const noexcept { return open_order_.size(); }
    [[nodiscard]] std::size_t closed_count() const noexcept;
    [[nodiscard]] std::uint64_t evicted_count() const noexcept { return evicted_count_; }
    [[nodiscard]] std::uint64_t merged_count() const noexcept { return merged_count_; }

    void reset();

private:
    static bool is_open_status(IntervalStatus status) noexcept {
        return status == IntervalStatus::Open || status == IntervalStatus::PartiallyRecovered;
    }

    static bool can_merge_ranges(
        std::uint64_t a_start,
        std::uint64_t a_end,
        std::uint64_t b_start,
        std::uint64_t b_end) noexcept;

    static void apply_end_timestamps(
        IntervalTimestampDomains& target,
        const TimestampDomainSnapshot& ts) noexcept;

    static void merge_domain_starts(
        IntervalTimestampDomains& target,
        const TimestampDomainSnapshot& ts) noexcept;

    void enforce_open_bounds(const std::string& scope_id);
    void remove_from_open_order(const std::string& interval_id);
    std::string next_interval_id();

    IncompleteIntervalTrackerConfig config_;
    std::unordered_map<std::string, TrackedIncompleteInterval> intervals_by_id_;
    std::vector<std::string> insertion_order_;
    std::vector<std::string> open_order_;
    std::unordered_map<std::string, std::vector<std::string>> open_by_scope_;
    std::uint64_t interval_counter_{0};
    std::uint64_t evicted_count_{0};
    std::uint64_t merged_count_{0};
};

} // namespace lob::ingestion::sequence_integrity
