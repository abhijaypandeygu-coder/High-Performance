#include "ingestion/timestamps/engine/timestamp_normalization_engine.hpp"

#include "ingestion/timestamps/conversion/timestamp_unit_converter.hpp"
#include "ingestion/timestamps/extraction/exchange_timestamp_extractor.hpp"
#include "ingestion/timestamps/extraction/receive_timestamp_extractor.hpp"
#include "ingestion/timestamps/ingestion_clock/ingestion_clock.hpp"

namespace lob::ingestion::timestamps {

namespace {

void add_diag_error(TimestampDiagnostics& diag,
                    std::string rule_id,
                    std::string code,
                    AnomalySeverity sev,
                    std::string msg) {
    if (static_cast<int>(sev) > static_cast<int>(diag.max_severity)) {
        diag.max_severity = sev;
    }
    if (sev == AnomalySeverity::Error || sev == AnomalySeverity::Fatal) {
        diag.valid = false;
    }
    diag.anomalies.push_back(TimestampAnomaly{
        std::move(rule_id), std::move(code), sev, std::move(msg)
    });
}

} // namespace

NormalizedTimestampSet TimestampNormalizationEngine::normalize(const sources::RawMarketRecord& record,
                                                               const TimestampContext& context,
                                                               std::uint64_t record_index) const {
    NormalizedTimestampSet out;
    out.source_id = record.source_id;
    out.record_index = record_index;
    out.record_id = record.source_sequence.has_value()
        ? (record.source_id + "#" + std::to_string(*record.source_sequence))
        : (record.source_id + "@" + std::to_string(record_index));
    out.config_version = context.config.config_version;
    out.history.config_version = context.config.config_version;
    out.history.run_id = context.run_id;

    const SourceTimestampConfig& src_cfg = context.config.for_source(record.source_id);

    // Capture local ingestion time at boundary
    std::int64_t current_wall_ns = IngestionClock::now_wall_ns();
    if (context.config.capture_local_ingestion_time) {
        const auto cap = IngestionClock::capture(context.capture_component, "M01.03_boundary");
        current_wall_ns = cap.wall_epoch_ns;
        out.ingestion_timestamp.epoch_nanoseconds = cap.wall_epoch_ns;
        out.ingestion_timestamp.valid = true;
        out.ingestion_timestamp.source_precision = sources::TimestampPrecision::Nanoseconds;
        out.ingestion_monotonic_ns = cap.monotonic_ns;
        out.ingestion_capture_component = cap.capture_component;
    }

    // 1. Extract and normalize exchange timestamp
    out.original_exchange = ExchangeTimestampExtractor::extract(record, src_cfg.exchange_timestamp);
    out.exchange_timestamp.source_precision = out.original_exchange.provenance.source_precision;

    if (!out.original_exchange.available) {
        if (src_cfg.exchange_timestamp.required) {
            add_diag_error(out.diagnostics, "TS_EXTRACT", "TS_MISSING_EXCHANGE", AnomalySeverity::Error,
                           "Missing required exchange timestamp for source '" + record.source_id + "'");
        }
    } else {
        if (context.config.record_transformation_history) {
            out.history.stages.push_back(TimestampTransformationStage{
                "Original",
                out.original_exchange.raw_value,
                to_string(out.original_exchange.provenance.original_unit),
                out.original_exchange.provenance.original_timezone,
                src_cfg.exchange_timestamp.field
            });
        }

        if (src_cfg.exchange_timestamp.format == TimestampFormatType::Iso8601) {
            const auto tz_res = tz_converter_.parse_iso8601_to_utc(
                out.original_exchange.raw_value,
                src_cfg.exchange_timestamp.timezone,
                context.config.consistency.ambiguous_timezone_policy);
            if (!tz_res.ok) {
                std::string code = "TS_TIMEZONE_ERROR";
                if (tz_res.error == TimezoneError::AmbiguousLocalTime) code = "TS_TIMEZONE_AMBIGUOUS";
                else if (tz_res.error == TimezoneError::NonexistentLocalTime) code = "TS_TIMEZONE_NONEXISTENT";
                add_diag_error(out.diagnostics, "TS_TIMEZONE", std::move(code), AnomalySeverity::Error, tz_res.message);
            } else {
                out.exchange_timestamp.epoch_nanoseconds = tz_res.utc_epoch_ns;
                out.exchange_timestamp.valid = true;
                if (tz_res.was_ambiguous) {
                    add_diag_error(out.diagnostics, "TS_TIMEZONE", "TS_TIMEZONE_AMBIGUOUS", AnomalySeverity::Warning,
                                   "Resolved ambiguous DST local time using configured policy");
                }
                if (context.config.record_transformation_history) {
                    out.history.stages.push_back(TimestampTransformationStage{
                        "Normalized",
                        std::to_string(tz_res.utc_epoch_ns),
                        "nanoseconds",
                        "UTC",
                        "ISO8601 -> UTC (" + tz_res.resolved_timezone + ")"
                    });
                }
            }
        } else if (out.original_exchange.numeric_value.has_value()) {
            const auto conv = TimestampUnitConverter::to_nanoseconds(
                *out.original_exchange.numeric_value,
                out.original_exchange.provenance.original_unit,
                context.config.consistency.allow_negative_epoch,
                src_cfg.exchange_timestamp.allow_unit_inference);
            if (!conv.ok) {
                const auto sev = (conv.error == UnitConversionError::Overflow)
                    ? AnomalySeverity::Fatal
                    : AnomalySeverity::Error;
                const std::string code = (conv.error == UnitConversionError::Overflow)
                    ? "TS_UNIT_OVERFLOW"
                    : "TS_UNIT_CONVERSION_ERROR";
                add_diag_error(out.diagnostics, "TS_UNIT", code, sev, conv.message);
            } else {
                out.exchange_timestamp.epoch_nanoseconds = conv.epoch_nanoseconds;
                out.exchange_timestamp.valid = true;
                out.original_exchange.provenance.unit_inferred = conv.unit_inferred;
                if (context.config.record_transformation_history) {
                    out.history.stages.push_back(TimestampTransformationStage{
                        "Normalized",
                        std::to_string(conv.epoch_nanoseconds),
                        "nanoseconds",
                        "UTC",
                        conv.unit_inferred ? "unit_inferred" : "exact_integer_conversion"
                    });
                }
            }
        }
    }

    // 2. Extract and normalize optional receive timestamp
    out.original_receive = ReceiveTimestampExtractor::extract(record, src_cfg.receive_timestamp);
    out.receive_timestamp.source_precision = out.original_receive.provenance.source_precision;

    if (out.original_receive.available && out.original_receive.numeric_value.has_value()) {
        const auto conv = TimestampUnitConverter::to_nanoseconds(
            *out.original_receive.numeric_value,
            out.original_receive.provenance.original_unit,
            context.config.consistency.allow_negative_epoch,
            src_cfg.receive_timestamp.allow_unit_inference);
        if (!conv.ok) {
            add_diag_error(out.diagnostics, "TS_RECEIVE_UNIT", "TS_RECEIVE_CONVERSION_ERROR",
                           AnomalySeverity::Error, conv.message);
        } else {
            out.receive_timestamp.epoch_nanoseconds = conv.epoch_nanoseconds;
            out.receive_timestamp.valid = true;
        }
    } else if (src_cfg.receive_timestamp.enabled && src_cfg.receive_timestamp.required) {
        add_diag_error(out.diagnostics, "TS_RECEIVE", "TS_MISSING_REQUIRED_RECEIVE",
                       AnomalySeverity::Error, "Missing required receive timestamp");
    }

    // 3. Consistency validation
    TimestampConsistencyValidator::validate(
        out, context.config.consistency, current_wall_ns, context.regression_tracker);

    if (!context.config.preserve_original_timestamp) {
        out.original_exchange.raw_value.clear();
        out.original_receive.raw_value.clear();
    }

    return out;
}

std::vector<NormalizedTimestampSet> TimestampNormalizationEngine::normalize_batch(
    std::span<const sources::RawMarketRecord> records,
    const TimestampContext& context,
    std::uint64_t starting_index) const {
    std::vector<NormalizedTimestampSet> results;
    results.reserve(records.size());
    for (std::size_t i = 0; i < records.size(); ++i) {
        results.push_back(normalize(records[i], context, starting_index + i));
    }
    return results;
}

} // namespace lob::ingestion::timestamps
