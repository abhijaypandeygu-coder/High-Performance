#include "ingestion/timestamps/extraction/exchange_timestamp_extractor.hpp"

namespace lob::ingestion::timestamps {

namespace {

TimestampUnit map_precision_to_unit(sources::TimestampPrecision p) {
    switch (p) {
        case sources::TimestampPrecision::Seconds: return TimestampUnit::Seconds;
        case sources::TimestampPrecision::Milliseconds: return TimestampUnit::Milliseconds;
        case sources::TimestampPrecision::Microseconds: return TimestampUnit::Microseconds;
        case sources::TimestampPrecision::Nanoseconds: return TimestampUnit::Nanoseconds;
        case sources::TimestampPrecision::Unknown: return TimestampUnit::Unknown;
    }
    return TimestampUnit::Unknown;
}

} // namespace

OriginalTimestamp ExchangeTimestampExtractor::extract(const sources::RawMarketRecord& record,
                                                      const TimestampFieldConfig& config) {
    OriginalTimestamp out;
    out.provenance.source_id = record.source_id;
    out.provenance.source_field = config.field;
    out.provenance.original_format = config.format;
    out.provenance.original_timezone = config.timezone;
    out.provenance.source_precision = record.source_timestamp_precision;

    if (config.unit != TimestampUnit::Unknown) {
        out.provenance.original_unit = config.unit;
    } else {
        out.provenance.original_unit = map_precision_to_unit(record.source_timestamp_precision);
    }

    if (!config.enabled) {
        out.provenance.extraction_status = ExtractionStatus::Disabled;
        out.available = false;
        return out;
    }

    if (record.source_timestamp.has_value()) {
        out.numeric_value = *record.source_timestamp;
        out.raw_value = std::to_string(*record.source_timestamp);
        out.available = true;
        out.provenance.extraction_status = ExtractionStatus::Extracted;
        return out;
    }

    // Check if an ISO8601 string or custom field was passed in source_metadata (e.g. "exchange_time=2026-11-30T09:15:00+05:30")
    if (!record.source_metadata.empty() && !config.field.empty()) {
        const std::string prefix = config.field + "=";
        const auto pos = record.source_metadata.find(prefix);
        if (pos != std::string::npos) {
            const std::size_t val_start = pos + prefix.size();
            std::size_t val_end = record.source_metadata.find_first_of(" ;,\n\r", val_start);
            if (val_end == std::string::npos) val_end = record.source_metadata.size();
            out.raw_value = record.source_metadata.substr(val_start, val_end - val_start);
            if (!out.raw_value.empty()) {
                out.available = true;
                out.provenance.extraction_status = ExtractionStatus::Extracted;
                return out;
            }
        }
    }

    out.available = false;
    out.provenance.extraction_status = ExtractionStatus::Missing;
    return out;
}

} // namespace lob::ingestion::timestamps
