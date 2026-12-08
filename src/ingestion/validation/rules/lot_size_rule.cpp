#include "ingestion/validation/rules/lot_size_rule.hpp"

namespace lob::ingestion::validation {

void LotSizeRule::validate(const sources::RawMarketRecord& record,
                           const ValidationContext& context,
                           RecordValidationState& state,
                           ValidationReport& report) const {
    if (!context.config.switches.lot_size_validation) {
        return;
    }

    if (!state.quantity_parsed || !state.parsed_quantity.has_value()) {
        return;
    }

    if (state.event_schema.has_value() && !state.event_schema->enforce_lot_size) {
        return;
    }

    // Zero quantity on CANCEL (e.g. full order cancel) is exempt from lot-step divisibility
    if (state.canonical_action == CanonicalEventAction::Cancel && state.parsed_quantity->is_zero()) {
        return;
    }

    if (!state.instrument_rule.has_value() || !state.instrument_rule->lot_size.has_value()) {
        const auto cat = (context.config.policies.missing_lot_size == PolicyAction::RequiresReview)
            ? QuarantineCategory::AmbiguousOrReviewRequired
            : QuarantineCategory::LotSizeViolation;
        add_validation_error(report, context, ValidationError{
            rule_id(),
            "LOT_SIZE_CONFIG_MISSING",
            "quantity",
            "instrument_lot_size",
            "missing",
            record.raw_quantity,
            "Missing lot_size configuration for instrument '" + state.resolved_instrument_id + "'",
            cat
        });
        return;
    }

    const DecimalValue& lot = *state.instrument_rule->lot_size;
    if (!lot.is_positive()) {
        add_validation_error(report, context, ValidationError{
            rule_id(),
            "LOT_SIZE_CONFIG_INVALID",
            "quantity",
            "positive_lot_size",
            "non_positive",
            state.instrument_rule->lot_size_str,
            "Invalid zero or negative lot_size configured for instrument '" + state.resolved_instrument_id + "'",
            QuarantineCategory::LotSizeViolation
        });
        return;
    }

    std::int64_t lots = 0;
    if (!DecimalValue::exact_divide(*state.parsed_quantity, lot, lots)) {
        add_validation_error(report, context, ValidationError{
            rule_id(),
            "LOT_SIZE_MISALIGNED",
            "quantity",
            "multiple_of_" + state.instrument_rule->lot_size_str,
            "numeric",
            record.raw_quantity,
            "Quantity '" + record.raw_quantity + "' is not a multiple of lot_size " +
                state.instrument_rule->lot_size_str + " for instrument '" + state.resolved_instrument_id + "'",
            QuarantineCategory::LotSizeViolation
        });
    }
}

} // namespace lob::ingestion::validation
