#include "ingestion/validation/rules/cross_field_rule.hpp"

namespace lob::ingestion::validation {

void CrossFieldRule::validate(const sources::RawMarketRecord& record,
                              const ValidationContext& context,
                              RecordValidationState& state,
                              ValidationReport& report) const {
    if (!context.config.switches.cross_field_validation || !state.event_action_valid) {
        return;
    }

    switch (state.canonical_action) {
        case CanonicalEventAction::Cancel: {
            const bool has_oid = record.raw_order_id.has_value() && !record.raw_order_id->empty();
            const bool has_px_and_side = !record.raw_price.empty() && !record.raw_side.empty();
            if (!has_oid && !has_px_and_side) {
                add_validation_error(report, context, ValidationError{
                    rule_id(),
                    "CROSS_CANCEL_MISSING_REFERENCE",
                    "order_id",
                    "order_id_or_price_side",
                    "missing",
                    "",
                    "CANCEL event must provide either 'order_id' or both 'price' and 'side'",
                    QuarantineCategory::MalformedRecord
                });
            }
            break;
        }
        case CanonicalEventAction::Modify: {
            const bool has_oid = record.raw_order_id.has_value() && !record.raw_order_id->empty();
            const bool has_mod_target = !record.raw_price.empty() || !record.raw_quantity.empty();
            if (!has_oid && record.raw_side.empty()) {
                add_validation_error(report, context, ValidationError{
                    rule_id(),
                    "CROSS_MODIFY_MISSING_REFERENCE",
                    "order_id",
                    "order_id_or_side",
                    "missing",
                    "",
                    "MODIFY event must provide 'order_id' or 'side' to identify target order",
                    QuarantineCategory::MalformedRecord
                });
            }
            if (!has_mod_target) {
                add_validation_error(report, context, ValidationError{
                    rule_id(),
                    "CROSS_MODIFY_NO_CHANGES",
                    "price_quantity",
                    "price_or_quantity",
                    "missing",
                    "",
                    "MODIFY event must specify modified 'price' or 'quantity'",
                    QuarantineCategory::MalformedRecord
                });
            }
            break;
        }
        case CanonicalEventAction::Trade: {
            if (state.quantity_parsed && state.parsed_quantity.has_value() && !state.parsed_quantity->is_positive()) {
                add_validation_error(report, context, ValidationError{
                    rule_id(),
                    "CROSS_TRADE_NON_POSITIVE_QTY",
                    "quantity",
                    "positive_quantity",
                    "non_positive",
                    record.raw_quantity,
                    "TRADE event must have strictly positive executed quantity",
                    QuarantineCategory::QuantityViolation
                });
            }
            break;
        }
        case CanonicalEventAction::Snapshot: {
            if (!state.side_valid || state.canonical_side == CanonicalSide::Unknown) {
                add_validation_error(report, context, ValidationError{
                    rule_id(),
                    "CROSS_SNAPSHOT_MISSING_SIDE",
                    "side",
                    "BUY_or_SELL",
                    record.raw_side,
                    record.raw_side,
                    "SNAPSHOT record must have a valid canonical side (BUY/SELL)",
                    QuarantineCategory::MalformedRecord
                });
            }
            break;
        }
        case CanonicalEventAction::Add:
        case CanonicalEventAction::Custom:
        case CanonicalEventAction::Unknown:
            break;
    }
}

} // namespace lob::ingestion::validation
