#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "order_book/core/price_tick.hpp"
#include "order_book/core/quantity.hpp"
#include "order_book/queues/priority_key.hpp"
#include "order_book/sides/side_types.hpp"

namespace lob::order_book::snapshot {

inline constexpr std::uint32_t kSnapshotSchemaVersion = 1;
inline constexpr std::uint32_t kBookImplVersion = 1;

struct SnapshotOrderRecord {
    core::OrderId order_id{0};
    sides::BookSide side{sides::BookSide::Bid};
    core::PriceTick price{0};
    core::Quantity original_quantity{0};
    core::Quantity remaining_quantity{0};
    queues::PriorityKey priority{};

    bool operator==(const SnapshotOrderRecord&) const noexcept = default;
};

struct SnapshotPriceLevelRecord {
    core::PriceTick price{0};
    sides::BookSide side{sides::BookSide::Bid};
    core::Quantity aggregate_quantity{0};
    core::OrderCount order_count{0};
    std::vector<SnapshotOrderRecord> orders; // FIFO head -> tail

    bool operator==(const SnapshotPriceLevelRecord&) const noexcept = default;
};

struct BookSnapshot {
    std::string format{"limit_order_book_snapshot"};
    std::uint32_t schema_version{kSnapshotSchemaVersion};
    std::uint32_t book_impl_version{kBookImplVersion};
    std::string snapshot_id;
    std::string instrument_id;
    std::uint64_t book_state_version{0};
    std::optional<std::int64_t> created_at_utc_ns;
    std::string snapshot_status{"complete"};
    std::string dataset_id;
    std::string replay_run_id;

    std::vector<SnapshotPriceLevelRecord> bids; // descending price
    std::vector<SnapshotPriceLevelRecord> asks; // ascending price

    std::string checksum_algorithm{"SHA-256"};
    std::string checksum;
};

enum class ValidationStatus : std::uint8_t {
    Valid = 0,
    ValidWithWarnings = 1,
    Invalid = 2,
    Incomplete = 3,
    UnsupportedVersion = 4
};

enum class SnapshotOpError : std::uint8_t {
    None = 0,
    FileNotFound,
    FileWriteFailed,
    InvalidJson,
    MissingField,
    InvalidFieldType,
    UnsupportedSchemaVersion,
    UnsupportedBookVersion,
    ChecksumMismatch,
    ValidationFailed,
    InstrumentMismatch,
    NumericOverflow
};

struct SnapshotValidationIssue {
    SnapshotOpError error{SnapshotOpError::None};
    std::optional<sides::BookSide> side;
    std::optional<core::PriceTick> price;
    std::optional<core::OrderId> order_id;
    std::string message;
};

struct SnapshotValidationResult {
    ValidationStatus status{ValidationStatus::Valid};
    std::size_t checks_performed{0};
    std::size_t checks_passed{0};
    std::size_t checks_failed{0};
    std::vector<SnapshotValidationIssue> issues;

    bool ok() const noexcept {
        return status == ValidationStatus::Valid ||
               status == ValidationStatus::ValidWithWarnings;
    }
};

struct SnapshotOpResult {
    SnapshotOpError error{SnapshotOpError::None};
    std::string snapshot_id;
    std::uint64_t book_state_version{0};
    std::string file_path;
    std::string message;

    bool ok() const noexcept { return error == SnapshotOpError::None; }
};

struct LoadSnapshotResult {
    SnapshotOpError error{SnapshotOpError::None};
    BookSnapshot snapshot{};
    std::string message;

    bool ok() const noexcept { return error == SnapshotOpError::None; }
};

} // namespace lob::order_book::snapshot
