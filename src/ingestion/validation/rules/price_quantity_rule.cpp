#include "ingestion/validation/rules/price_quantity_rule.hpp"

namespace lob::ingestion::validation {

void PriceQuantityRule::validate(const sources::RawMarketRecord& record,
                                 const ValidationContext& context,
                                 RecordValidationState& state,
                                 ValidationReport& report) const {
    const InstrumentRule default_rule{};
    const InstrumentRule& rule = state.instrument_rule.has_value() ? *state.instrument_rule : default_rule;

    // Price range checks
    if (context.config.switches.price_range && state.price_parsed && state.parsed_price.has_value()) {
        const DecimalValue& px = *state.parsed_price;
        if (rule.require_positive_price && !px.is_positive()) {
            add_validation_error(report, context, ValidationError{
                rule_id(),
                "PRICE_NOT_POSITIVE",
                "price",
                "positive_decimal",
                "decimal",
                record.raw_price,
                "Price must be strictly positive for instrument '" + state.resolved_instrument_id + "'",
                QuarantineCategory::PriceViolation
            });
        }
        if (px.scale > rule.max_price_precision) {
            add_validation_error(report, context, ValidationError{
                rule_id(),
                "PRICE_PRECISION_EXCEEDED",
                "price",
                "scale<=" + std::to_string(rule.max_price_precision),
                "scale=" + std::to_string(px.scale),
                record.raw_price,
                "Price decimal precision exceeds maximum allowed precision",
                QuarantineCategory::PriceViolation
            });
        }
        if (rule.min_price.has_value()) {
            int cmp = 0;
            if (DecimalValue::compare(px, *rule.min_price, cmp) && cmp < 0) {
                add_validation_error(report, context, ValidationError{
                    rule_id(),
                    "PRICE_BELOW_MIN",
                    "price",
                    ">=" + std::to_string(rule.min_price->mantissa),
                    "decimal",
                    record.raw_price,
                    "Price is below configured minimum limit",
                    QuarantineCategory::PriceViolation
                });
            }
        }
        if (rule.max_price.has_value()) {
            int cmp = 0;
            if (DecimalValue::compare(px, *rule.max_price, cmp) && cmp > 0) {
                add_validation_error(report, context, ValidationError{
                    rule_id(),
                    "PRICE_ABOVE_MAX",
                    "price",
                    "<=" + std::to_string(rule.max_price->mantissa),
                    "decimal",
                    record.raw_price,
                    "Price exceeds configured maximum limit",
                    QuarantineCategory::PriceViolation
                });
            }
        }
    }

    // Quantity range checks
    if (context.config.switches.quantity_range && state.quantity_parsed && state.parsed_quantity.has_value()) {
        const DecimalValue& qty = *state.parsed_quantity;
        const bool require_pos = state.event_schema.has_value()
            ? state.event_schema->require_positive_quantity
            : true;

        if (qty.is_negative) {
            add_validation_error(report, context, ValidationError{
                rule_id(),
                "QUANTITY_NEGATIVE",
                "quantity",
                "non_negative_numeric",
                "negative",
                record.raw_quantity,
                "Quantity cannot be negative",
                QuarantineCategory::QuantityViolation
            });
        } else if (require_pos && !qty.is_positive()) {
            add_validation_error(report, context, ValidationError{
                rule_id(),
                "QUANTITY_NOT_POSITIVE",
                "quantity",
                "positive_numeric",
                "zero",
                record.raw_quantity,
                "Quantity must be greater than zero for event '" + state.canonical_action_name + "'",
                QuarantineCategory::QuantityViolation
            });
        }

        if (!rule.allow_fractional_quantity && qty.scale > 0) {
            // Check if fractional digits are non-zero (e.g., 10.50 vs 10)
            i128_t div = 1;
            if (DecimalValue::pow10_u128(qty.scale, div) && (qty.mantissa % div != 0)) {
                add_validation_error(report, context, ValidationError{
                    rule_id(),
                    "QUANTITY_FRACTIONAL_PROHIBITED",
                    "quantity",
                    "integer",
                    "fractional_decimal",
                    record.raw_quantity,
                    "Fractional quantity is prohibited for instrument '" + state.resolved_instrument_id + "'",
                    QuarantineCategory::QuantityViolation
                });
            }
        }

        if (qty.scale > rule.max_quantity_precision) {
            add_validation_error(report, context, ValidationError{
                rule_id(),
                "QUANTITY_PRECISION_EXCEEDED",
                "quantity",
                "scale<=" + std::to_string(rule.max_quantity_precision),
                "scale=" + std::to_string(qty.scale),
                record.raw_quantity,
                "Quantity decimal precision exceeds maximum allowed precision",
                QuarantineCategory::QuantityViolation
            });
        }

        if (rule.min_quantity.has_value()) {
            int cmp = 0;
            if (DecimalValue::compare(qty, *rule.min_quantity, cmp) && cmp < 0) {
                add_validation_error(report, context, ValidationError{
                    rule_id(),
                    "QUANTITY_BELOW_MIN",
                    "quantity",
                    ">=" + std::to_string(rule.min_quantity->mantissa),
                    "numeric",
                    record.raw_quantity,
                    "Quantity is below configured minimum limit",
                    QuarantineCategory::QuantityViolation
                });
            }
        }
        if (rule.max_quantity.has_value()) {
            int cmp = 0;
            if (DecimalValue::compare(qty, *rule.max_quantity, cmp) && cmp > 0) {
                add_validation_error(report, context, ValidationError{
                    rule_id(),
                    "QUANTITY_ABOVE_MAX",
                    "quantity",
                    "<=" + std::to_string(rule.max_quantity->mantissa),
                    "numeric",
                    record.raw_quantity,
                    "Quantity exceeds configured maximum limit",
                    QuarantineCategory::QuantityViolation
                });
            }
        }
    }
}

} // namespace lob::ingestion::validation
