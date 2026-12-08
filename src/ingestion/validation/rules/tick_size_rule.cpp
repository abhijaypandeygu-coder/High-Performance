#include "ingestion/validation/rules/tick_size_rule.hpp"

namespace lob::ingestion::validation {

void TickSizeRule::validate(const sources::RawMarketRecord& record,
                            const ValidationContext& context,
                            RecordValidationState& state,
                            ValidationReport& report) const {
    if (!context.config.switches.tick_size_validation) {
        return;
    }

    if (!state.price_parsed || !state.parsed_price.has_value()) {
        return;
    }

    if (state.event_schema.has_value() && !state.event_schema->enforce_tick_size) {
        return;
    }

    if (!state.instrument_rule.has_value() || !state.instrument_rule->tick_size.has_value()) {
        const auto cat = (context.config.policies.missing_tick_size == PolicyAction::RequiresReview)
            ? QuarantineCategory::AmbiguousOrReviewRequired
            : QuarantineCategory::TickSizeViolation;
        add_validation_error(report, context, ValidationError{
            rule_id(),
            "TICK_SIZE_CONFIG_MISSING",
            "price",
            "instrument_tick_size",
            "missing",
            record.raw_price,
            "Missing tick_size configuration for instrument '" + state.resolved_instrument_id + "'",
            cat
        });
        return;
    }

    const DecimalValue& tick = *state.instrument_rule->tick_size;
    if (!tick.is_positive()) {
        add_validation_error(report, context, ValidationError{
            rule_id(),
            "TICK_SIZE_CONFIG_INVALID",
            "price",
            "positive_tick_size",
            "non_positive",
            state.instrument_rule->tick_size_str,
            "Invalid zero or negative tick_size configured for instrument '" + state.resolved_instrument_id + "'",
            QuarantineCategory::TickSizeViolation
        });
        return;
    }

    std::int64_t ticks = 0;
    if (!DecimalValue::exact_divide(*state.parsed_price, tick, ticks)) {
        add_validation_error(report, context, ValidationError{
            rule_id(),
            "TICK_SIZE_MISALIGNED",
            "price",
            "multiple_of_" + state.instrument_rule->tick_size_str,
            "decimal",
            record.raw_price,
            "Price '" + record.raw_price + "' is not aligned to tick_size " +
                state.instrument_rule->tick_size_str + " for instrument '" + state.resolved_instrument_id + "'",
            QuarantineCategory::TickSizeViolation
        });
        return;
    }

    state.calculated_price_ticks = ticks;
    report.calculated_price_ticks = ticks;
}

} // namespace lob::ingestion::validation
