#pragma once

#include <cstddef>
#include <cstdint>
#include <deque>
#include <optional>
#include <string>
#include <unordered_map>

#include "ingestion/sequence_integrity/sequence_config.hpp"
#include "ingestion/sequence_integrity/sequence_scope.hpp"
#include "ingestion/sequence_integrity/sequence_types.hpp"

namespace lob::ingestion::sequence_integrity {

struct DuplicateCheckResult {
    DuplicateClassification classification{DuplicateClassification::None};
    SequenceDisposition disposition{SequenceDisposition::Accept};
    std::optional<std::uint64_t> first_seen_record_index;
    std::optional<std::int64_t> first_seen_timestamp_ns;
    std::string first_seen_fingerprint;
    std::optional<SequenceAnomaly> anomaly;
};

class DuplicateDetector {
public:
    explicit DuplicateDetector(std::size_t default_history_capacity = 1024);

    [[nodiscard]] DuplicateCheckResult check_and_record(
        const SequenceScopeKey& scope,
        std::uint64_t sequence_number,
        const std::string& payload_fingerprint,
        std::uint64_t record_index,
        std::optional<std::int64_t> timestamp_ns,
        const SequencePolicy& policy);

    void reset_scope(const SequenceScopeKey& scope);
    void reset_all();

    [[nodiscard]] std::size_t tracked_entries(const SequenceScopeKey& scope) const noexcept;
    [[nodiscard]] std::size_t scope_count() const noexcept { return scopes_.size(); }
    [[nodiscard]] std::uint64_t eviction_count() const noexcept { return eviction_count_; }

private:
    struct HistoryEntry {
        std::uint64_t sequence_number{0};
        std::string payload_fingerprint;
        std::uint64_t record_index{0};
        std::optional<std::int64_t> timestamp_ns;
    };

    struct ScopeHistory {
        std::deque<std::uint64_t> fifo_order;
        std::unordered_map<std::uint64_t, HistoryEntry> entries;
    };

    std::size_t default_history_capacity_{1024};
    std::unordered_map<SequenceScopeKey, ScopeHistory> scopes_;
    std::uint64_t eviction_count_{0};
    std::uint64_t anomaly_counter_{0};
};

} // namespace lob::ingestion::sequence_integrity
