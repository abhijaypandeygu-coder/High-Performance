#include "ingestion/validation/rules/required_field_rule.hpp"

namespace lob::ingestion::validation {

void RequiredFieldRule::validate(const sources::RawMarketRecord& record,
                                 const ValidationContext& context,
                                 RecordValidationState& state,
                                 ValidationReport& report) const {
    if (!context.config.switches.required_fields) {
        return;
    }

    auto emit_missing = [&](const std::string& field, const std::string& code, const std::string& msg) {
        add_validation_error(report, context, ValidationError{
            rule_id(),
            code,
            field,
            "non_empty",
            "missing",
            "",
            msg,
            QuarantineCategory::MissingRequiredField
        });
    };

    if (record.source_id.empty()) {
        emit_missing("source_id", "REQ_MISSING_SOURCE_ID", "Missing mandatory field 'source_id'");
    }

    if (record.source_instrument_id.empty() && record.internal_instrument_id.empty()) {
        emit_missing("instrument", "REQ_MISSING_INSTRUMENT_ID",
                     "Missing mandatory instrument identifier (source_instrument_id and internal_instrument_id are empty)");
    } else if (context.config.policies.require_internal_instrument_id && record.internal_instrument_id.empty()) {
        emit_missing("internal_instrument_id", "REQ_MISSING_INTERNAL_INSTRUMENT_ID",
                     "Missing required internal_instrument_id");
    }

    if (!record.source_timestamp.has_value()) {
        emit_missing("timestamp", "REQ_MISSING_TIMESTAMP", "Missing mandatory field 'timestamp'");
    }

    if (record.raw_event_type.empty()) {
        emit_missing("event_type", "REQ_MISSING_EVENT_TYPE", "Missing mandatory field 'event_type'");
    }

    const EventSchema fallback{};
    const EventSchema& schema = state.event_schema.has_value() ? *state.event_schema : fallback;

    if (schema.side == FieldRequirement::Required && record.raw_side.empty()) {
        emit_missing("side", "REQ_MISSING_SIDE",
                     "Missing mandatory field 'side' for event '" + schema.action_name + "'");
    }
    if (schema.price == FieldRequirement::Required && record.raw_price.empty()) {
        emit_missing("price", "REQ_MISSING_PRICE",
                     "Missing mandatory field 'price' for event '" + schema.action_name + "'");
    }
    if (schema.quantity == FieldRequirement::Required && record.raw_quantity.empty()) {
        emit_missing("quantity", "REQ_MISSING_QUANTITY",
                     "Missing mandatory field 'quantity' for event '" + schema.action_name + "'");
    }
    if (schema.order_id == FieldRequirement::Required &&
        (!record.raw_order_id.has_value() || record.raw_order_id->empty())) {
        emit_missing("order_id", "REQ_MISSING_ORDER_ID",
                     "Missing mandatory field 'order_id' for event '" + schema.action_name + "'");
    }
    if (schema.sequence == FieldRequirement::Required && !record.source_sequence.has_value()) {
        emit_missing("sequence", "REQ_MISSING_SEQUENCE",
                     "Missing mandatory field 'sequence' for event '" + schema.action_name + "'");
    }
}

} // namespace lob::ingestion::validation
