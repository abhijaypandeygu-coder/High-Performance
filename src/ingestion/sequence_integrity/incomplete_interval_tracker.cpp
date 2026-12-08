#include "ingestion/sequence_integrity/incomplete_interval_tracker.hpp"

#include <algorithm>
#include <limits>

namespace lob::ingestion::sequence_integrity {

IncompleteIntervalTracker::IncompleteIntervalTracker(IncompleteIntervalTrackerConfig config)
    : config_(std::move(config)) {}

bool IncompleteIntervalTracker::can_merge_ranges(
    std::uint64_t a_start,
    std::uint64_t a_end,
    std::uint64_t b_start,
    std::uint64_t b_end) noexcept {
    // Adjacent or overlapping ranges without uint64 overflow.
    const std::uint64_t a_end_plus_one =
        (a_end < std::numeric_limits<std::uint64_t>::max()) ? (a_end + 1) : a_end;
    const std::uint64_t b_end_plus_one =
        (b_end < std::numeric_limits<std::uint64_t>::max()) ? (b_end + 1) : b_end;
    return a_start <= b_end_plus_one && b_start <= a_end_plus_one;
}

void IncompleteIntervalTracker::apply_end_timestamps(
    IntervalTimestampDomains& target,
    const TimestampDomainSnapshot& ts) noexcept {
    // Never mix domains and never fabricate missing boundaries.
    if (ts.exchange_timestamp_ns.has_value()) {
        target.exchange_end_ns = ts.exchange_timestamp_ns;
    }
    if (ts.receive_timestamp_ns.has_value()) {
        target.receive_end_ns = ts.receive_timestamp_ns;
    }
    if (ts.ingestion_timestamp_ns.has_value()) {
        target.ingestion_end_ns = ts.ingestion_timestamp_ns;
    }
}

void IncompleteIntervalTracker::merge_domain_starts(
    IntervalTimestampDomains& target,
    const TimestampDomainSnapshot& ts) noexcept {
    auto merge_min = [](std::optional<std::int64_t>& dst, const std::optional<std::int64_t>& src) {
        if (!src.has_value()) {
            return;
        }
        if (!dst.has_value() || *src < *dst) {
            dst = src;
        }
    };
    merge_min(target.exchange_start_ns, ts.exchange_timestamp_ns);
    merge_min(target.receive_start_ns, ts.receive_timestamp_ns);
    merge_min(target.ingestion_start_ns, ts.ingestion_timestamp_ns);
}

std::string IncompleteIntervalTracker::next_interval_id() {
    ++interval_counter_;
    return "int-" + std::to_string(interval_counter_);
}

void IncompleteIntervalTracker::remove_from_open_order(const std::string& interval_id) {
    open_order_.erase(
        std::remove(open_order_.begin(), open_order_.end(), interval_id),
        open_order_.end());

    const auto it = intervals_by_id_.find(interval_id);
    if (it != intervals_by_id_.end()) {
        auto sit = open_by_scope_.find(it->second.interval.scope_id);
        if (sit != open_by_scope_.end()) {
            sit->second.erase(
                std::remove(sit->second.begin(), sit->second.end(), interval_id),
                sit->second.end());
        }
    }
}

void IncompleteIntervalTracker::enforce_open_bounds(const std::string& scope_id) {
    auto evict_interval = [this](const std::string& id, const char* reason) {
        auto it = intervals_by_id_.find(id);
        if (it != intervals_by_id_.end() && is_open_status(it->second.interval.status)) {
            it->second.interval.status = IntervalStatus::Unresolved;
            if (!it->second.interval.notes.empty()) {
                it->second.interval.notes.append("; ");
            }
            it->second.interval.notes.append(reason);
            ++evicted_count_;
        }
        remove_from_open_order(id);
    };

    if (config_.max_open_intervals_per_scope > 0) {
        auto sit = open_by_scope_.find(scope_id);
        while (sit != open_by_scope_.end() &&
               sit->second.size() > config_.max_open_intervals_per_scope) {
            const std::string oldest_id = sit->second.front();
            evict_interval(oldest_id, "evicted due to per-scope open interval bound");
            sit = open_by_scope_.find(scope_id);
        }
    }

    if (config_.max_total_open_intervals > 0) {
        while (open_order_.size() > config_.max_total_open_intervals) {
            const std::string oldest_id = open_order_.front();
            evict_interval(oldest_id, "evicted due to global open interval bound");
        }
    }
}

TrackedIncompleteInterval IncompleteIntervalTracker::open_from_gap(
    const SequenceScopeKey& scope,
    const SequenceGap& gap,
    const TimestampDomainSnapshot& timestamps) {
    const std::uint64_t start_seq = gap.expected_start_sequence;
    const std::uint64_t end_seq =
        gap.observed_sequence > start_seq ? (gap.observed_sequence - 1) : start_seq;

    TimestampDomainSnapshot effective_ts = timestamps;
    // Do NOT fabricate missing domains; only use what is explicitly provided.
    return open_interval(scope, start_seq, end_seq, gap.gap_id, effective_ts, gap.notes);
}

TrackedIncompleteInterval IncompleteIntervalTracker::open_interval(
    const SequenceScopeKey& scope,
    std::uint64_t start_sequence,
    std::uint64_t end_sequence,
    const std::string& related_gap_id,
    const TimestampDomainSnapshot& timestamps,
    const std::string& notes) {
    if (end_sequence < start_sequence) {
        std::swap(start_sequence, end_sequence);
    }

    const std::string scope_id = scope.canonical_id();

    if (config_.merge_adjacent_or_overlapping) {
        auto sit = open_by_scope_.find(scope_id);
        if (sit != open_by_scope_.end()) {
            for (const std::string& existing_id : sit->second) {
                auto it = intervals_by_id_.find(existing_id);
                if (it == intervals_by_id_.end() || !is_open_status(it->second.interval.status)) {
                    continue;
                }
                auto& existing = it->second;
                if (can_merge_ranges(
                        existing.interval.start_sequence,
                        existing.interval.end_sequence,
                        start_sequence,
                        end_sequence)) {
                    existing.interval.start_sequence =
                        std::min(existing.interval.start_sequence, start_sequence);
                    existing.interval.end_sequence =
                        std::max(existing.interval.end_sequence, end_sequence);
                    existing.interval.missing_count =
                        (existing.interval.end_sequence - existing.interval.start_sequence) + 1;
                    if (existing.interval.recovered_count > existing.interval.missing_count) {
                        existing.interval.recovered_count = existing.interval.missing_count;
                    }
                    merge_domain_starts(existing.timestamps, timestamps);
                    if (!related_gap_id.empty() && existing.interval.related_gap_id.empty()) {
                        existing.interval.related_gap_id = related_gap_id;
                    }
                    if (!notes.empty()) {
                        if (!existing.interval.notes.empty()) {
                            existing.interval.notes.append("; ");
                        }
                        existing.interval.notes.append(notes);
                    }
                    ++merged_count_;
                    return existing;
                }
            }
        }
    }

    TrackedIncompleteInterval tracked;
    tracked.interval.interval_id = next_interval_id();
    tracked.interval.scope_id = scope_id;
    tracked.interval.start_sequence = start_sequence;
    tracked.interval.end_sequence = end_sequence;
    tracked.interval.missing_count = (end_sequence - start_sequence) + 1;
    tracked.interval.recovered_count = 0;
    tracked.interval.status = IntervalStatus::Open;
    tracked.interval.opened_at_timestamp_ns = timestamps.exchange_timestamp_ns;
    tracked.interval.related_gap_id = related_gap_id;
    tracked.interval.notes = notes;

    tracked.timestamps.exchange_start_ns = timestamps.exchange_timestamp_ns;
    tracked.timestamps.receive_start_ns = timestamps.receive_timestamp_ns;
    tracked.timestamps.ingestion_start_ns = timestamps.ingestion_timestamp_ns;

    const std::string id = tracked.interval.interval_id;
    intervals_by_id_.emplace(id, tracked);
    insertion_order_.push_back(id);
    open_order_.push_back(id);
    open_by_scope_[scope_id].push_back(id);

    enforce_open_bounds(scope_id);

    return intervals_by_id_.at(id);
}

std::optional<TrackedIncompleteInterval> IncompleteIntervalTracker::record_partial_recovery(
    const std::string& interval_id,
    std::uint64_t newly_recovered_count,
    const TimestampDomainSnapshot& timestamps,
    const std::string& notes) {
    auto it = intervals_by_id_.find(interval_id);
    if (it == intervals_by_id_.end() || !is_open_status(it->second.interval.status)) {
        return std::nullopt;
    }

    auto& tracked = it->second;
    const std::uint64_t remaining =
        tracked.interval.missing_count > tracked.interval.recovered_count
            ? (tracked.interval.missing_count - tracked.interval.recovered_count)
            : 0;
    const std::uint64_t added = std::min(newly_recovered_count, remaining);
    tracked.interval.recovered_count += added;

    if (!notes.empty()) {
        if (!tracked.interval.notes.empty()) {
            tracked.interval.notes.append("; ");
        }
        tracked.interval.notes.append(notes);
    }

    if (tracked.interval.recovered_count >= tracked.interval.missing_count) {
        tracked.interval.status = IntervalStatus::Recovered;
        apply_end_timestamps(tracked.timestamps, timestamps);
        if (timestamps.exchange_timestamp_ns.has_value()) {
            tracked.interval.closed_at_timestamp_ns = timestamps.exchange_timestamp_ns;
        }
        remove_from_open_order(interval_id);
    } else if (tracked.interval.recovered_count > 0) {
        tracked.interval.status = IntervalStatus::PartiallyRecovered;
    }

    return tracked;
}

std::optional<TrackedIncompleteInterval> IncompleteIntervalTracker::close_as_recovered(
    const std::string& interval_id,
    const TimestampDomainSnapshot& timestamps,
    const std::string& notes) {
    auto it = intervals_by_id_.find(interval_id);
    if (it == intervals_by_id_.end() || !is_open_status(it->second.interval.status)) {
        return std::nullopt;
    }

    auto& tracked = it->second;
    tracked.interval.status = IntervalStatus::Recovered;
    tracked.interval.recovered_count = tracked.interval.missing_count;
    apply_end_timestamps(tracked.timestamps, timestamps);
    if (timestamps.exchange_timestamp_ns.has_value()) {
        tracked.interval.closed_at_timestamp_ns = timestamps.exchange_timestamp_ns;
    }
    if (!notes.empty()) {
        if (!tracked.interval.notes.empty()) {
            tracked.interval.notes.append("; ");
        }
        tracked.interval.notes.append(notes);
    }

    remove_from_open_order(interval_id);
    return tracked;
}

std::optional<TrackedIncompleteInterval> IncompleteIntervalTracker::close_as_unresolved(
    const std::string& interval_id,
    const TimestampDomainSnapshot& timestamps,
    const std::string& notes) {
    auto it = intervals_by_id_.find(interval_id);
    if (it == intervals_by_id_.end() || !is_open_status(it->second.interval.status)) {
        return std::nullopt;
    }

    auto& tracked = it->second;
    tracked.interval.status = IntervalStatus::Unresolved;
    apply_end_timestamps(tracked.timestamps, timestamps);
    if (timestamps.exchange_timestamp_ns.has_value()) {
        tracked.interval.closed_at_timestamp_ns = timestamps.exchange_timestamp_ns;
    }
    if (!notes.empty()) {
        if (!tracked.interval.notes.empty()) {
            tracked.interval.notes.append("; ");
        }
        tracked.interval.notes.append(notes);
    }

    remove_from_open_order(interval_id);
    return tracked;
}

std::size_t IncompleteIntervalTracker::close_by_gap_id(
    const std::string& gap_id,
    IntervalStatus final_status,
    const TimestampDomainSnapshot& timestamps,
    const std::string& notes) {
    if (gap_id.empty() || is_open_status(final_status)) {
        return 0;
    }

    std::vector<std::string> to_close;
    for (const std::string& id : open_order_) {
        const auto it = intervals_by_id_.find(id);
        if (it != intervals_by_id_.end() && it->second.interval.related_gap_id == gap_id) {
            to_close.push_back(id);
        }
    }

    for (const std::string& id : to_close) {
        auto& tracked = intervals_by_id_.at(id);
        tracked.interval.status = final_status;
        if (final_status == IntervalStatus::Recovered) {
            tracked.interval.recovered_count = tracked.interval.missing_count;
        }
        apply_end_timestamps(tracked.timestamps, timestamps);
        if (timestamps.exchange_timestamp_ns.has_value()) {
            tracked.interval.closed_at_timestamp_ns = timestamps.exchange_timestamp_ns;
        }
        if (!notes.empty()) {
            if (!tracked.interval.notes.empty()) {
                tracked.interval.notes.append("; ");
            }
            tracked.interval.notes.append(notes);
        }
        remove_from_open_order(id);
    }

    return to_close.size();
}

std::size_t IncompleteIntervalTracker::close_all_open_without_recovery(
    const TimestampDomainSnapshot& timestamps,
    const std::string& notes) {
    std::vector<std::string> to_close = open_order_;
    for (const std::string& id : to_close) {
        auto it = intervals_by_id_.find(id);
        if (it == intervals_by_id_.end()) {
            continue;
        }
        auto& tracked = it->second;
        tracked.interval.status = IntervalStatus::ClosedWithoutRecovery;
        apply_end_timestamps(tracked.timestamps, timestamps);
        if (timestamps.exchange_timestamp_ns.has_value()) {
            tracked.interval.closed_at_timestamp_ns = timestamps.exchange_timestamp_ns;
        }
        if (!notes.empty()) {
            if (!tracked.interval.notes.empty()) {
                tracked.interval.notes.append("; ");
            }
            tracked.interval.notes.append(notes);
        }
    }
    open_order_.clear();
    open_by_scope_.clear();
    return to_close.size();
}

std::optional<TrackedIncompleteInterval> IncompleteIntervalTracker::get_interval(
    const std::string& interval_id) const {
    const auto it = intervals_by_id_.find(interval_id);
    if (it == intervals_by_id_.end()) {
        return std::nullopt;
    }
    return it->second;
}

std::vector<TrackedIncompleteInterval> IncompleteIntervalTracker::open_intervals(
    const SequenceScopeKey& scope) const {
    std::vector<TrackedIncompleteInterval> out;
    const auto sit = open_by_scope_.find(scope.canonical_id());
    if (sit == open_by_scope_.end()) {
        return out;
    }
    for (const std::string& id : sit->second) {
        const auto it = intervals_by_id_.find(id);
        if (it != intervals_by_id_.end() && is_open_status(it->second.interval.status)) {
            out.push_back(it->second);
        }
    }
    return out;
}

std::vector<TrackedIncompleteInterval> IncompleteIntervalTracker::all_open_intervals() const {
    std::vector<TrackedIncompleteInterval> out;
    out.reserve(open_order_.size());
    for (const std::string& id : open_order_) {
        const auto it = intervals_by_id_.find(id);
        if (it != intervals_by_id_.end()) {
            out.push_back(it->second);
        }
    }
    return out;
}

std::vector<TrackedIncompleteInterval> IncompleteIntervalTracker::closed_intervals(
    const SequenceScopeKey& scope) const {
    const std::string scope_id = scope.canonical_id();
    std::vector<TrackedIncompleteInterval> out;
    for (const std::string& id : insertion_order_) {
        const auto it = intervals_by_id_.find(id);
        if (it != intervals_by_id_.end() &&
            it->second.interval.scope_id == scope_id &&
            !is_open_status(it->second.interval.status)) {
            out.push_back(it->second);
        }
    }
    return out;
}

std::vector<TrackedIncompleteInterval> IncompleteIntervalTracker::all_closed_intervals() const {
    std::vector<TrackedIncompleteInterval> out;
    for (const std::string& id : insertion_order_) {
        const auto it = intervals_by_id_.find(id);
        if (it != intervals_by_id_.end() && !is_open_status(it->second.interval.status)) {
            out.push_back(it->second);
        }
    }
    return out;
}

std::vector<TrackedIncompleteInterval> IncompleteIntervalTracker::all_intervals() const {
    std::vector<TrackedIncompleteInterval> out;
    out.reserve(insertion_order_.size());
    for (const std::string& id : insertion_order_) {
        const auto it = intervals_by_id_.find(id);
        if (it != intervals_by_id_.end()) {
            out.push_back(it->second);
        }
    }
    return out;
}

std::size_t IncompleteIntervalTracker::closed_count() const noexcept {
    return intervals_by_id_.size() >= open_order_.size()
               ? (intervals_by_id_.size() - open_order_.size())
               : 0;
}

void IncompleteIntervalTracker::reset() {
    intervals_by_id_.clear();
    insertion_order_.clear();
    open_order_.clear();
    open_by_scope_.clear();
    interval_counter_ = 0;
    evicted_count_ = 0;
    merged_count_ = 0;
}

} // namespace lob::ingestion::sequence_integrity
