#pragma once

#include <string>

#include "ingestion/sources/common/raw_market_record.hpp"

namespace lob::ingestion::timestamps {

enum class TimestampUnit {
    Unknown,
    Seconds,
    Milliseconds,
    Microseconds,
    Nanoseconds
};

enum class TimestampFormatType {
    EpochNumeric,
    Iso8601
};

enum class TimestampSourceRole {
    Exchange,
    ProviderReceive,
    LocalIngestion
};

enum class ReceiveTimeSemantics {
    Unspecified,
    ProviderGatewayReceive,
    ClientNetworkReceive,
    FeedHandlerReceive,
    LocalApplicationReceive
};

enum class ExtractionStatus {
    Extracted,
    Missing,
    ParseFailed,
    Disabled
};

inline std::string to_string(TimestampUnit unit) {
    switch (unit) {
        case TimestampUnit::Unknown: return "unknown";
        case TimestampUnit::Seconds: return "seconds";
        case TimestampUnit::Milliseconds: return "milliseconds";
        case TimestampUnit::Microseconds: return "microseconds";
        case TimestampUnit::Nanoseconds: return "nanoseconds";
    }
    return "unknown";
}

inline std::string to_string(TimestampFormatType fmt) {
    switch (fmt) {
        case TimestampFormatType::EpochNumeric: return "epoch_numeric";
        case TimestampFormatType::Iso8601: return "iso8601";
    }
    return "unknown";
}

inline std::string to_string(ReceiveTimeSemantics sem) {
    switch (sem) {
        case ReceiveTimeSemantics::Unspecified: return "unspecified";
        case ReceiveTimeSemantics::ProviderGatewayReceive: return "provider_gateway_receive";
        case ReceiveTimeSemantics::ClientNetworkReceive: return "client_network_receive";
        case ReceiveTimeSemantics::FeedHandlerReceive: return "feed_handler_receive";
        case ReceiveTimeSemantics::LocalApplicationReceive: return "local_application_receive";
    }
    return "unspecified";
}

inline std::string to_string(ExtractionStatus st) {
    switch (st) {
        case ExtractionStatus::Extracted: return "extracted";
        case ExtractionStatus::Missing: return "missing";
        case ExtractionStatus::ParseFailed: return "parse_failed";
        case ExtractionStatus::Disabled: return "disabled";
    }
    return "unknown";
}

struct TimestampProvenance {
    std::string source_id;
    std::string source_field;
    TimestampUnit original_unit{TimestampUnit::Unknown};
    TimestampFormatType original_format{TimestampFormatType::EpochNumeric};
    std::string original_timezone{"UTC"};
    sources::TimestampPrecision source_precision{sources::TimestampPrecision::Unknown};
    ReceiveTimeSemantics semantics{ReceiveTimeSemantics::Unspecified};
    ExtractionStatus extraction_status{ExtractionStatus::Missing};
    bool unit_inferred{false};
};

} // namespace lob::ingestion::timestamps
