#include "ingestion/validation/engine/schema_validation_engine.hpp"

#include <chrono>

#include "ingestion/validation/rules/cross_field_rule.hpp"
#include "ingestion/validation/rules/data_type_rule.hpp"
#include "ingestion/validation/rules/event_action_rule.hpp"
#include "ingestion/validation/rules/lot_size_rule.hpp"
#include "ingestion/validation/rules/order_side_rule.hpp"
#include "ingestion/validation/rules/price_quantity_rule.hpp"
#include "ingestion/validation/rules/required_field_rule.hpp"
#include "ingestion/validation/rules/tick_size_rule.hpp"

namespace lob::ingestion::validation {

namespace {

std::int64_t now_epoch_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}

} // namespace

SchemaValidationEngine::SchemaValidationEngine() {
    register_default_rules();
}

void SchemaValidationEngine::register_rule(std::unique_ptr<IValidationRule> rule) {
    if (rule) {
        rules_.push_back(std::move(rule));
    }
}

void SchemaValidationEngine::register_default_rules() {
    rules_.clear();
    // Deterministic pipeline order:
    // 1. Event action resolution (sets event-specific schema)
    // 2. Required fields (uses resolved event schema)
    // 3. Data types & safe decimal parsing
    // 4. Order side canonicalization
    // 5. Price & quantity range checks
    // 6. Exact tick-size alignment
    // 7. Exact lot-size / step alignment
    // 8. Cross-field consistency
    register_rule(std::make_unique<EventActionRule>());
    register_rule(std::make_unique<RequiredFieldRule>());
    register_rule(std::make_unique<DataTypeRule>());
    register_rule(std::make_unique<OrderSideRule>());
    register_rule(std::make_unique<PriceQuantityRule>());
    register_rule(std::make_unique<TickSizeRule>());
    register_rule(std::make_unique<LotSizeRule>());
    register_rule(std::make_unique<CrossFieldRule>());
}

ValidationReport SchemaValidationEngine::validate(const sources::RawMarketRecord& record,
                                                  const ValidationContext& context,
                                                  std::uint64_t record_index) const {
    ValidationReport report;
    report.source_id = record.source_id;
    report.record_index = record_index;
    report.record_id = record.source_sequence.has_value()
        ? (record.source_id + "#" + std::to_string(*record.source_sequence))
        : (record.source_id + "@" + std::to_string(record_index));

    RecordValidationState state;
    state.record_index = record_index;
    state.resolved_instrument_id = !record.internal_instrument_id.empty()
        ? record.internal_instrument_id
        : record.source_instrument_id;
    report.instrument_id = state.resolved_instrument_id;

    if (!state.resolved_instrument_id.empty()) {
        state.instrument_rule = context.schema_registry.find_instrument_rule(state.resolved_instrument_id);
    }

    report.schema_version = context.schema_registry.schema_version();
    report.instrument_rule_version = state.instrument_rule.has_value()
        ? state.instrument_rule->rule_version
        : context.schema_registry.instrument_rule_version();
    report.validation_timestamp_ns = now_epoch_ns();

    for (const auto& rule : rules_) {
        rule->validate(record, context, state, report);
        if (!context.config.policies.collect_all_errors && !report.errors.empty()) {
            break;
        }
    }

    if (report.errors.empty()) {
        report.status = ValidationStatus::Valid;
    } else {
        bool only_review = true;
        for (const auto& cat : report.categories) {
            if (cat != QuarantineCategory::AmbiguousOrReviewRequired) {
                only_review = false;
                break;
            }
        }
        report.status = only_review ? ValidationStatus::RequiresReview : ValidationStatus::Invalid;
    }

    return report;
}

BatchValidationReport SchemaValidationEngine::validate_batch(
    std::span<const sources::RawMarketRecord> records,
    const ValidationContext& context,
    std::uint64_t starting_index) const {
    BatchValidationReport batch;
    batch.reports.reserve(records.size());
    batch.valid_indices.reserve(records.size());

    for (std::size_t i = 0; i < records.size(); ++i) {
        auto rep = validate(records[i], context, starting_index + i);
        if (rep.status == ValidationStatus::Valid) {
            batch.valid_indices.push_back(i);
            batch.valid_count++;
        } else if (rep.status == ValidationStatus::RequiresReview) {
            batch.review_indices.push_back(i);
            batch.review_count++;
        } else {
            batch.invalid_indices.push_back(i);
            batch.invalid_count++;
        }
        batch.reports.push_back(std::move(rep));
    }
    return batch;
}

} // namespace lob::ingestion::validation
