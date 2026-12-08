#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "ingestion/sources/common/source_error.hpp"

namespace lob::ingestion::sources {

enum class TimestampPrecision {
    Unknown,
    Seconds,
    Milliseconds,
    Microseconds,
    Nanoseconds
};

enum class ErrorHandlingPolicy {
    FailFast,
    QuarantineAndContinue,
    RecordAuditOnly
};

struct RejectedRecord {
    std::uint64_t record_index{0};
    std::string raw_payload;
    SourceError error;
};

struct RawMarketRecord {
    std::string source_id;
    std::string source_instrument_id;
    std::string internal_instrument_id;

    std::string raw_event_type;
    std::string raw_side;
    std::string raw_price;
    std::string raw_quantity;
    std::optional<std::string> raw_order_id;

    std::optional<std::int64_t> source_timestamp;
    TimestampPrecision source_timestamp_precision{TimestampPrecision::Nanoseconds};
    std::int64_t receive_timestamp{0};

    std::optional<std::uint64_t> source_sequence;
    std::string source_metadata;
};

struct ReadBatchResult {
    std::vector<RawMarketRecord> records;
    std::vector<RejectedRecord> rejected_records;
    std::uint64_t batch_index{0};
    bool end_of_stream{false};
};

} // namespace lob::ingestion::sources
