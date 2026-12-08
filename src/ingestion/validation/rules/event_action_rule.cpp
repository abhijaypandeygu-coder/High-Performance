#include "ingestion/validation/rules/event_action_rule.hpp"

namespace lob::ingestion::validation {

void EventActionRule::validate(const sources::RawMarketRecord& record,
                               const ValidationContext& context,
                               RecordValidationState& state,
                               ValidationReport& report) const {
    report.original_event_action = record.raw_event_type;

    if (!context.config.switches.event_action_validation) {
        state.event_action_valid = true;
        return;
    }

    if (record.raw_event_type.empty()) {
        // Missing event_type is reported by RequiredFieldRule
        return;
    }

    const auto lookup = context.schema_registry.resolve_event_action(
        record.source_id,
        record.raw_event_type,
        context.config.policies.case_sensitive_aliases);

    if (lookup.status == SchemaRegistry::AliasLookupStatus::Ambiguous) {
        add_validation_error(report, context, ValidationError{
            rule_id(),
            "EVENT_ACTION_AMBIGUOUS",
            "event_type",
            "unambiguous_event_action",
            "string",
            record.raw_event_type,
            "Ambiguous event action alias '" + record.raw_event_type + "' for source '" + record.source_id + "'",
            QuarantineCategory::InvalidEventAction
        });
        return;
    }

    if (lookup.status == SchemaRegistry::AliasLookupStatus::NotFound) {
        const auto cat = (context.config.policies.unknown_event_action == PolicyAction::RequiresReview)
            ? QuarantineCategory::AmbiguousOrReviewRequired
            : QuarantineCategory::InvalidEventAction;
        add_validation_error(report, context, ValidationError{
            rule_id(),
            "EVENT_ACTION_UNSUPPORTED",
            "event_type",
            "canonical_event_action",
            "string",
            record.raw_event_type,
            "Unsupported event action '" + record.raw_event_type + "'",
            cat
        });
        return;
    }

    state.canonical_action = lookup.canonical_action;
    state.canonical_action_name = lookup.canonical_action_name;
    state.event_schema = context.schema_registry.find_event_schema(lookup.canonical_action_name);
    state.event_action_valid = true;

    report.canonical_event_action = lookup.canonical_action;
    report.canonical_action_name = lookup.canonical_action_name;
}

} // namespace lob::ingestion::validation
