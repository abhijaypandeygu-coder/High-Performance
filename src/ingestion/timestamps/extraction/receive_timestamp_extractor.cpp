#include "ingestion/timestamps/extraction/receive_timestamp_extractor.hpp"

namespace lob::ingestion::timestamps {

OriginalTimestamp ReceiveTimestampExtractor::extract(const sources::RawMarketRecord& record,
                                                     const TimestampFieldConfig& config) {
    OriginalTimestamp out;
    out.provenance.source_id = record.source_id;
    out.provenance.source_field = config.field;
    out.provenance.original_format = config.format;
    out.provenance.original_timezone = config.timezone;
    out.provenance.original_unit = config.unit;
    out.provenance.semantics = config.semantics;
    out.provenance.source_precision = sources::TimestampPrecision::Nanoseconds;

    if (!config.enabled) {
        out.provenance.extraction_status = ExtractionStatus::Disabled;
        out.available = false;
        return out;
    }

    if (record.receive_timestamp > 0) {
        out.numeric_value = record.receive_timestamp;
        out.raw_value = std::to_string(record.receive_timestamp);
        out.available = true;
        out.provenance.extraction_status = ExtractionStatus::Extracted;
        return out;
    }

    out.available = false;
    out.provenance.extraction_status = ExtractionStatus::Missing;
    return out;
}

} // namespace lob::ingestion::timestamps
