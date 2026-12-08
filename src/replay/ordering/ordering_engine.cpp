#include "replay/ordering/ordering_engine.hpp"

#include <algorithm>
#include <memory>
#include <utility>

#include <spdlog/spdlog.h>

#include "replay/ordering/composite_ordering_policy.hpp"
#include "replay/ordering/deterministic_sequence_assigner.hpp"
#include "replay/ordering/event_order_validator.hpp"
#include "replay/ordering/event_tie_breaker.hpp"
#include "replay/ordering/ordering_diagnostics.hpp"
#include "replay/ordering/ordering_policy.hpp"
#include "replay/ordering/sequence_ordering_policy.hpp"
#include "replay/ordering/source_priority_resolver.hpp"
#include "replay/ordering/timestamp_ordering_policy.hpp"

namespace lob::replay::ordering {

namespace {

[[nodiscard]] std::unique_ptr<IEventOrderingPolicy> make_policy(OrderingMode mode) {
    switch (mode) {
        case OrderingMode::SequenceFirst:
            return std::make_unique<SequenceOrderingPolicy>();
        case OrderingMode::TimestampFirst:
            return std::make_unique<TimestampOrderingPolicy>();
        case OrderingMode::Composite:
            return std::make_unique<CompositeOrderingPolicy>();
    }
    return std::make_unique<SequenceOrderingPolicy>();
}

[[nodiscard]] std::optional<std::int64_t> extract_timestamp_ns(
    const lob::ingestion::event_normalization::NormalizedMarketEvent& event,
    TimestampField field) noexcept {
    switch (field) {
        case TimestampField::Exchange:
            return event.timestamps.exchange_timestamp.epoch_nanoseconds;
        case TimestampField::Receive:
            return event.timestamps.receive_timestamp.epoch_nanoseconds;
        case TimestampField::Ingestion:
            return event.timestamps.ingestion_timestamp.epoch_nanoseconds;
    }
    return std::nullopt;
}

} // namespace

OrderingEngine::OrderingEngine(OrderingConfiguration config, std::uint64_t initial_ordinal)
    : config_(std::move(config)), initial_ordinal_(initial_ordinal) {
    if (config_.configuration_fingerprint.empty()) {
        config_.configuration_fingerprint = OrderingConfigLoader::compute_fingerprint(config_);
    }
}

const OrderingConfiguration& OrderingEngine::config() const noexcept {
    return config_;
}

std::uint64_t OrderingEngine::initial_ordinal() const noexcept {
    return initial_ordinal_;
}

OrderingResult OrderingEngine::order(
    const std::vector<lob::ingestion::event_normalization::NormalizedMarketEvent>& events) const {
    OrderingResult result;
    result.summary.total_input_events = events.size();
    result.summary.configuration_fingerprint = config_.configuration_fingerprint.empty()
        ? OrderingConfigLoader::compute_fingerprint(config_)
        : config_.configuration_fingerprint;

    const auto validation_res = OrderingConfigLoader::validate(config_);
    if (!validation_res.ok()) {
        result.ok = false;
        OrderingDiagnostic diag;
        diag.code = OrderingDiagnosticCode::INVALID_SOURCE_PRIORITY;
        diag.severity = DiagnosticSeverity::Fatal;
        diag.message = "Invalid ordering configuration: " + validation_res.error().message;
        result.diagnostics.push_back(diag);
        result.summary.fatal_count = 1;
        result.summary.diagnostics_by_code[to_string(diag.code)] = 1;
        spdlog::error(
            "ordering_engine_config_invalid fingerprint={} error={}",
            result.summary.configuration_fingerprint,
            validation_res.error().message);
        return result;
    }

    const SourcePriorityResolver priority_resolver(config_);
    const EventTieBreaker tie_breaker(config_);
    OrderingDiagnosticsCollector diagnostics;
    const EventOrderValidator validator;
    const DeterministicSequenceAssigner assigner(initial_ordinal_);
    const auto policy = make_policy(config_.mode);

    const bool pre_ok = validator.validate_pre_order(events, config_, priority_resolver, diagnostics);
    if (!pre_ok || diagnostics.has_fatal()) {
        result.ok = false;
        result.diagnostics = diagnostics.diagnostics();
        diagnostics.populate_summary(result.summary);
        spdlog::error(
            "ordering_engine_pre_validation_failed mode={} total_input={} fatals={} errors={}",
            to_string(config_.mode),
            result.summary.total_input_events,
            result.summary.fatal_count,
            result.summary.error_count);
        return result;
    }

    std::vector<OrderingKeyEntry> entries =
        policy->precompute_keys(events, config_, priority_resolver, diagnostics);

    std::vector<OrderingKeyEntry> accepted_entries;
    accepted_entries.reserve(entries.size());

    for (const auto& entry : entries) {
        if (entry.fail_fast) {
            result.ok = false;
        }
        if (!entry.accepted) {
            if (entry.event != nullptr) {
                result.rejected_events.push_back(*entry.event);
            }
            continue;
        }
        if (entry.unresolved) {
            if (entry.event != nullptr) {
                result.unresolved_events.push_back(*entry.event);
            }
            continue;
        }
        accepted_entries.push_back(entry);
    }

    if (!result.ok || diagnostics.has_fatal()) {
        result.ok = false;
        result.summary.rejected_events = result.rejected_events.size();
        result.summary.unresolved_events = result.unresolved_events.size();
        result.diagnostics = diagnostics.diagnostics();
        diagnostics.populate_summary(result.summary);
        spdlog::error(
            "ordering_engine_key_precomputation_failed mode={} total_input={} rejected={} unresolved={} fatals={}",
            to_string(config_.mode),
            result.summary.total_input_events,
            result.summary.rejected_events,
            result.summary.unresolved_events,
            result.summary.fatal_count);
        return result;
    }

    std::stable_sort(
        accepted_entries.begin(),
        accepted_entries.end(),
        [&](const OrderingKeyEntry& lhs, const OrderingKeyEntry& rhs) {
            return policy->compare(lhs, rhs, tie_breaker);
        });

    const bool post_ok = validator.validate_post_order(accepted_entries, config_, tie_breaker, diagnostics);
    if (!post_ok || diagnostics.has_fatal()) {
        result.ok = false;
    }

    std::vector<OrderingDecision> decisions;
    decisions.reserve(accepted_entries.size());
    for (const auto& entry : accepted_entries) {
        OrderingDecision decision;
        decision.input_ordinal = entry.original_input_ordinal;
        decision.source_priority = entry.resolved_source_priority;
        decision.sequence_scope = entry.scope_id;
        decision.accepted = true;
        decision.unresolved = false;
        if (entry.event != nullptr) {
            decision.event_id = entry.event->event_id;
            decision.source_id = entry.event->source.source_id;
            decision.instrument_id = entry.event->instrument_id;
            decision.sequence_number = entry.event->sequence.sequence_number;
            decision.selected_timestamp_field = config_.primary_timestamp_field;
            decision.selected_timestamp_ns =
                extract_timestamp_ns(*entry.event, config_.primary_timestamp_field);
        }
        decisions.push_back(std::move(decision));
    }

    assigner.assign(accepted_entries, result.ordered_events, decisions);
    result.decisions = std::move(decisions);

    result.summary.ordered_events = result.ordered_events.size();
    result.summary.rejected_events = result.rejected_events.size();
    result.summary.unresolved_events = result.unresolved_events.size();
    result.diagnostics = diagnostics.diagnostics();
    diagnostics.populate_summary(result.summary);

    spdlog::info(
        "ordering_engine_completed mode={} policy={} total_input={} ordered={} rejected={} unresolved={} warnings={} errors={} fatals={} fingerprint={}",
        to_string(config_.mode),
        policy->name(),
        result.summary.total_input_events,
        result.summary.ordered_events,
        result.summary.rejected_events,
        result.summary.unresolved_events,
        result.summary.warning_count,
        result.summary.error_count,
        result.summary.fatal_count,
        result.summary.configuration_fingerprint);

    return result;
}

} // namespace lob::replay::ordering
