#include "ingestion/validation/rules/data_type_rule.hpp"

#include <algorithm>

namespace lob::ingestion::validation {

namespace {

std::optional<TimestampFormat> to_ts_format(sources::TimestampPrecision p) {
    switch (p) {
        case sources::TimestampPrecision::Seconds: return TimestampFormat::UnixSeconds;
        case sources::TimestampPrecision::Milliseconds: return TimestampFormat::UnixMilliseconds;
        case sources::TimestampPrecision::Microseconds: return TimestampFormat::UnixMicroseconds;
        case sources::TimestampPrecision::Nanoseconds: return TimestampFormat::UnixNanoseconds;
        case sources::TimestampPrecision::Unknown: return std::nullopt;
    }
    return std::nullopt;
}

} // namespace

void DataTypeRule::validate(const sources::RawMarketRecord& record,
                            const ValidationContext& context,
                            RecordValidationState& state,
                            ValidationReport& report) const {
    if (!context.config.switches.data_types) {
        if (!record.raw_price.empty()) {
            auto [dec, err] = DecimalValue::parse(record.raw_price);
            if (err == DecimalParseError::None && dec.has_value()) {
                state.parsed_price = dec;
                state.price_parsed = true;
            }
        }
        if (!record.raw_quantity.empty()) {
            auto [dec, err] = DecimalValue::parse(record.raw_quantity);
            if (err == DecimalParseError::None && dec.has_value()) {
                state.parsed_quantity = dec;
                state.quantity_parsed = true;
            }
        }
        state.timestamp_valid = record.source_timestamp.has_value();
        return;
    }

    // Timestamp type & configured format check
    if (record.source_timestamp.has_value()) {
        auto fmt = to_ts_format(record.source_timestamp_precision);
        const auto& accepted = context.config.accepted_timestamp_formats;
        if (!fmt.has_value() ||
            std::find(accepted.begin(), accepted.end(), *fmt) == accepted.end()) {
            add_validation_error(report, context, ValidationError{
                rule_id(),
                "TYPE_UNSUPPORTED_TIMESTAMP_FORMAT",
                "timestamp",
                "configured_timestamp_precision",
                "unknown_or_unconfigured",
                std::to_string(*record.source_timestamp),
                "Timestamp precision is unknown or not in accepted_timestamp_formats",
                QuarantineCategory::DataTypeViolation
            });
        } else if (*record.source_timestamp < 0) {
            add_validation_error(report, context, ValidationError{
                rule_id(),
                "TYPE_NEGATIVE_TIMESTAMP",
                "timestamp",
                "non_negative_int64",
                "negative_int64",
                std::to_string(*record.source_timestamp),
                "Timestamp cannot be negative",
                QuarantineCategory::DataTypeViolation
            });
        } else {
            state.timestamp_valid = true;
        }
    }

    // Price decimal parsing
    if (!record.raw_price.empty()) {
        auto [dec, err] = DecimalValue::parse(record.raw_price);
        if (err != DecimalParseError::None || !dec.has_value()) {
            std::string code = "TYPE_INVALID_DECIMAL";
            std::string msg = "Invalid decimal representation for 'price': '" + record.raw_price + "'";
            if (err == DecimalParseError::Overflow) {
                code = "TYPE_PRICE_OVERFLOW";
                msg = "Numeric overflow parsing 'price': '" + record.raw_price + "'";
            } else if (err == DecimalParseError::NonFiniteOrNan) {
                code = "TYPE_PRICE_NON_FINITE";
                msg = "Non-finite or NaN value in 'price': '" + record.raw_price + "'";
            } else if (err == DecimalParseError::TooManyDecimals) {
                code = "TYPE_PRICE_PRECISION_OVERFLOW";
                msg = "Excessive decimal places in 'price': '" + record.raw_price + "'";
            }
            add_validation_error(report, context, ValidationError{
                rule_id(),
                std::move(code),
                "price",
                "decimal",
                "string",
                record.raw_price,
                std::move(msg),
                QuarantineCategory::DataTypeViolation
            });
        } else {
            state.parsed_price = dec;
            state.price_parsed = true;
        }
    }

    // Quantity decimal/integer parsing
    if (!record.raw_quantity.empty()) {
        auto [dec, err] = DecimalValue::parse(record.raw_quantity);
        if (err != DecimalParseError::None || !dec.has_value()) {
            std::string code = "TYPE_INVALID_QUANTITY";
            std::string msg = "Invalid numeric representation for 'quantity': '" + record.raw_quantity + "'";
            if (err == DecimalParseError::Overflow) {
                code = "TYPE_QUANTITY_OVERFLOW";
                msg = "Numeric overflow parsing 'quantity': '" + record.raw_quantity + "'";
            } else if (err == DecimalParseError::NonFiniteOrNan) {
                code = "TYPE_QUANTITY_NON_FINITE";
                msg = "Non-finite or NaN value in 'quantity': '" + record.raw_quantity + "'";
            }
            add_validation_error(report, context, ValidationError{
                rule_id(),
                std::move(code),
                "quantity",
                "numeric",
                "string",
                record.raw_quantity,
                std::move(msg),
                QuarantineCategory::DataTypeViolation
            });
        } else {
            state.parsed_quantity = dec;
            state.quantity_parsed = true;
        }
    }
}

} // namespace lob::ingestion::validation
