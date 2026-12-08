#include "ingestion/validation/rules/order_side_rule.hpp"

namespace lob::ingestion::validation {

void OrderSideRule::validate(const sources::RawMarketRecord& record,
                             const ValidationContext& context,
                             RecordValidationState& state,
                             ValidationReport& report) const {
    report.original_side = record.raw_side;

    if (!context.config.switches.side_validation) {
        state.side_valid = true;
        return;
    }

    if (record.raw_side.empty()) {
        // Missing required side is handled by RequiredFieldRule; optional/conditional empty side is valid
        if (!state.event_schema.has_value() || state.event_schema->side != FieldRequirement::Required) {
            state.side_valid = true;
        }
        return;
    }

    const auto lookup = context.schema_registry.resolve_side(
        record.source_id,
        record.raw_side,
        context.config.policies.case_sensitive_aliases);

    if (lookup.status == SchemaRegistry::AliasLookupStatus::Ambiguous) {
        add_validation_error(report, context, ValidationError{
            rule_id(),
            "SIDE_AMBIGUOUS",
            "side",
            "BUY_or_SELL",
            "string",
            record.raw_side,
            "Ambiguous side alias '" + record.raw_side + "' for source '" + record.source_id + "'",
            QuarantineCategory::InvalidOrderSide
        });
        return;
    }

    if (lookup.status == SchemaRegistry::AliasLookupStatus::NotFound) {
        const auto cat = (context.config.policies.unknown_side == PolicyAction::RequiresReview)
            ? QuarantineCategory::AmbiguousOrReviewRequired
            : QuarantineCategory::InvalidOrderSide;
        add_validation_error(report, context, ValidationError{
            rule_id(),
            "SIDE_INVALID",
            "side",
            "BUY_or_SELL",
            "string",
            record.raw_side,
            "Unknown or unsupported order side '" + record.raw_side + "'",
            cat
        });
        return;
    }

    state.canonical_side = lookup.canonical_side;
    state.side_valid = true;
    report.canonical_side = lookup.canonical_side;
}

} // namespace lob::ingestion::validation
