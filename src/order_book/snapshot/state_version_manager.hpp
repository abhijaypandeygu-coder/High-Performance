#pragma once

#include <cstdint>

namespace lob::order_book::snapshot {

/// Tracks the monotonically increasing logical book-state version.
/// Incremented once per committed state-changing transaction; never incremented
/// by read-only queries, failed mutations, or snapshot captures.
class BookStateVersionManager {
public:
    BookStateVersionManager() noexcept = default;
    explicit BookStateVersionManager(std::uint64_t initial_version) noexcept
        : current_version_(initial_version) {}

    std::uint64_t current_version() const noexcept { return current_version_; }
    std::uint64_t previous_snapshot_version() const noexcept { return previous_snapshot_version_; }

    /// Advances version by 1 after a committed logical book mutation.
    std::uint64_t commit_mutation() noexcept { return ++current_version_; }

    /// Records the version at which a snapshot was captured.
    void mark_snapshot_captured(std::uint64_t version) noexcept {
        previous_snapshot_version_ = version;
    }

    /// Restores logical version from a validated snapshot.
    void restore_version(std::uint64_t version) noexcept {
        current_version_ = version;
        previous_snapshot_version_ = version;
    }

    std::uint64_t version_gap_since_last_snapshot() const noexcept {
        return current_version_ >= previous_snapshot_version_
            ? (current_version_ - previous_snapshot_version_)
            : 0;
    }

private:
    std::uint64_t current_version_{0};
    std::uint64_t previous_snapshot_version_{0};
};

} // namespace lob::order_book::snapshot
