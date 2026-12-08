#include "ingestion/event_normalization/event_normalization_coordinator.hpp"

#include <chrono>
#include <utility>

#include <nlohmann/json.hpp>

#include "ingestion/event_normalization/add_order_mapper.hpp"
#include "ingestion/event_normalization/cancel_order_mapper.hpp"
#include "ingestion/event_normalization/depth_snapshot_mapper.hpp"
#include "ingestion/event_normalization/event_type_mapper.hpp"
#include "ingestion/event_normalization/modify_order_mapper.hpp"
#include "ingestion/event_normalization/normalized_event_validator.hpp"
#include "ingestion/event_normalization/trade_event_mapper.hpp"

namespace lob::ingestion::event_normalization {

EventNormalizationCoordinator::EventNormalizationCoordinator(
    MappingProfileRegistry profile_registry,
    InstrumentIdResolver instrument_resolver,
    EventNormalizationCoordinatorConfig config)
    : profile_registry_(std::move(profile_registry)),
      instrument_resolver_(std::move(instrument_resolver)),
      config_(std::move(config)),
      metrics_(config_.latency_window_capacity) {}

EventNormalizationCoordinator::ExtractedSourceContext
EventNormalizationCoordinator::extract_source_context(const sources::RawMarketRecord& record) {
    ExtractedSourceContext ctx;
    if (record.source_metadata.empty() || record.source_metadata.front() != '{') {
        return ctx;
    }
    try {
        const auto j = nlohmann::json::parse(record.source_metadata);
        if (!j.is_object()) {
            return ctx;
        }
        auto read_str = [&j](const char* key) -> std::string {
            auto it = j.find(key);
            if (it != j.end() && it->is_string()) {
                return it->get<std::string>();
            }
            return {};
        };
        ctx.provider_id = read_str("provider_id");
        ctx.feed_id = read_str("feed_id");
        ctx.exchange_id = read_str("exchange_id");
        if (ctx.exchange_id.empty()) {
            ctx.exchange_id = read_str("venue_id");
        }
    } catch (...) {
        // Non-JSON or malformed metadata is preserved verbatim in NormalizedSourceMetadata.
    }
    return ctx;
}

std::optional<std::int64_t> EventNormalizationCoordinator::select_primary_timestamp_ns(
    const timestamps::NormalizedTimestampSet& ts) {
    if (ts.exchange_timestamp.valid && ts.exchange_timestamp.epoch_nanoseconds.has_value()) {
        return ts.exchange_timestamp.epoch_nanoseconds;
    }
    if (ts.receive_timestamp.valid && ts.receive_timestamp.epoch_nanoseconds.has_value()) {
        return ts.receive_timestamp.epoch_nanoseconds;
    }
    if (ts.ingestion_timestamp.valid && ts.ingestion_timestamp.epoch_nanoseconds.has_value()) {
        return ts.ingestion_timestamp.epoch_nanoseconds;
    }
    return std::nullopt;
}

std::string EventNormalizationCoordinator::build_deterministic_event_id(
    const std::string& source_id,
    const std::string& instrument_id,
    CanonicalEventType event_type,
    std::uint64_t record_index,
    const std::optional<std::uint64_t>& sequence_number) {
    std::string id;
    id.reserve(source_id.size() + instrument_id.size() + 48);
    id += source_id.empty() ? "src" : source_id;
    id += ':';
    id += instrument_id;
    id += ':';
    id += to_string(event_type);
    id += ':';
    if (sequence_number.has_value()) {
        id += "seq";
        id += std::to_string(*sequence_number);
        id += ':';
    }
    id += "idx";
    id += std::to_string(record_index);
    return id;
}

void EventNormalizationCoordinator::record_diagnostic_if_needed(
    const sources::RawMarketRecord& record,
    std::uint64_t record_index,
    const NormalizationResult& result) {
    if (result.status == NormalizationStatus::Normalized && result.warnings.empty()) {
        return;
    }
    if (diagnostics_.size() >= config_.max_diagnostic_entries) {
        return;
    }
    NormalizationDiagnosticEntry entry;
    entry.record_index = record_index;
    entry.source_id = record.source_id;
    entry.raw_instrument_id = record.source_instrument_id.empty()
                                  ? record.internal_instrument_id
                                  : record.source_instrument_id;
    entry.raw_event_type = record.raw_event_type;
    entry.status = result.status;
    entry.errors = result.errors;
    entry.warnings = result.warnings;
    diagnostics_.push_back(std::move(entry));
}

NormalizationResult EventNormalizationCoordinator::normalize_record(
    const sources::RawMarketRecord& record,
    const validation::ValidationReport& validation_report,
    const timestamps::NormalizedTimestampSet& timestamps,
    const sequence_integrity::SequenceIntegrityEventResult& sequence_result,
    std::uint64_t record_index) {
    return normalize_record(record, &validation_report, timestamps, &sequence_result, record_index);
}

NormalizationResult EventNormalizationCoordinator::normalize_record(
    const sources::RawMarketRecord& record,
    const validation::ValidationReport* validation_report,
    const timestamps::NormalizedTimestampSet& timestamps,
    const sequence_integrity::SequenceIntegrityEventResult* sequence_result,
    std::uint64_t record_index) {
    // Step 1: Start timing & initialize result
    const auto start_tp = std::chrono::steady_clock::now();
    NormalizationResult result;
    result.status = NormalizationStatus::Failed;

    const std::string instrument_hint = !record.internal_instrument_id.empty()
                                            ? record.internal_instrument_id
                                            : record.source_instrument_id;

    auto finish_failure = [&](CanonicalEventType event_type_hint, bool upstream_reject) {
        const auto elapsed_ns = static_cast<std::uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now() - start_tp)
                .count());
        result.status = NormalizationStatus::Failed;
        if (upstream_reject) {
            metrics_.record_upstream_rejection(record.source_id, instrument_hint, elapsed_ns);
        } else {
            metrics_.record_result(result, record.source_id, instrument_hint, event_type_hint,
                                   elapsed_ns);
        }
        record_diagnostic_if_needed(record, record_index, result);
        return result;
    };

    // Step 2: Check upstream M01.02 ValidationReport
    if (validation_report != nullptr && config_.reject_invalid_upstream_validation &&
        !validation_report->is_valid()) {
        result.errors.push_back(NormalizationError{
            NormalizationErrorCode::INVARIANT_VIOLATION,
            "validation_report",
            "Upstream M01.02 validation failed with status " +
                validation::to_string(validation_report->status),
            validation::to_string(validation_report->status),
            "EventNormalizationCoordinator"
        });
        return finish_failure(CanonicalEventType::Unknown, true);
    }

    // Step 3: Check upstream M01.04 SequenceIntegrityEventResult disposition
    if (sequence_result != nullptr) {
        if (config_.reject_excluded_sequence_events &&
            sequence_result->final_disposition ==
                sequence_integrity::SequenceDisposition::Exclude) {
            result.errors.push_back(NormalizationError{
                NormalizationErrorCode::INVARIANT_VIOLATION,
                "sequence_disposition",
                "Upstream M01.04 sequence integrity excluded this record",
                sequence_integrity::to_string(sequence_result->final_disposition),
                "EventNormalizationCoordinator"
            });
            return finish_failure(CanonicalEventType::Unknown, true);
        }
        if (config_.reject_quarantined_sequence_events &&
            sequence_result->final_disposition ==
                sequence_integrity::SequenceDisposition::Quarantine) {
            result.errors.push_back(NormalizationError{
                NormalizationErrorCode::INVARIANT_VIOLATION,
                "sequence_disposition",
                "Upstream M01.04 sequence integrity quarantined this record",
                sequence_integrity::to_string(sequence_result->final_disposition),
                "EventNormalizationCoordinator"
            });
            return finish_failure(CanonicalEventType::Unknown, true);
        }
    }

    // Step 4: Extract source/provider/feed/exchange context from RawMarketRecord
    const ExtractedSourceContext src_ctx = extract_source_context(record);

    // Step 5: Resolve MappingProfile via MappingProfileRegistry
    const auto profile_opt =
        profile_registry_.resolve(record.source_id, src_ctx.provider_id, src_ctx.feed_id);
    if (!profile_opt.has_value()) {
        result.errors.push_back(NormalizationError{
            NormalizationErrorCode::MISSING_MAPPING_PROFILE,
            "source_id",
            "No mapping profile resolved for source '" + record.source_id + "'",
            record.source_id,
            "MappingProfileRegistry"
        });
        return finish_failure(CanonicalEventType::Unknown, false);
    }
    const MappingProfile& profile = *profile_opt;

    // Step 6: Extract primary event timestamp from M01.03 NormalizedTimestampSet
    const auto primary_ts_ns = select_primary_timestamp_ns(timestamps);
    if (config_.require_valid_timestamp && !primary_ts_ns.has_value()) {
        result.errors.push_back(NormalizationError{
            NormalizationErrorCode::INVALID_TIMESTAMP,
            "timestamps",
            "No valid exchange, receive, or ingestion timestamp available",
            "",
            "EventNormalizationCoordinator"
        });
        return finish_failure(CanonicalEventType::Unknown, false);
    }

    // Step 7: Resolve canonical InstrumentReference (temporal lookup via primary_event_time_ns)
    InstrumentResolutionQuery inst_query;
    inst_query.raw_instrument_id = record.source_instrument_id;
    inst_query.internal_instrument_id = record.internal_instrument_id;
    inst_query.source_id = record.source_id;
    inst_query.provider_id = src_ctx.provider_id;
    inst_query.exchange_id = src_ctx.exchange_id;
    inst_query.event_time_ns = primary_ts_ns;

    const auto inst_res = instrument_resolver_.resolve(inst_query);
    if (!inst_res.ok || !inst_res.instrument.has_value()) {
        if (inst_res.error.has_value()) {
            result.errors.push_back(*inst_res.error);
        } else {
            result.errors.push_back(NormalizationError{
                NormalizationErrorCode::UNKNOWN_INSTRUMENT,
                "instrument_id",
                "Failed to resolve instrument reference",
                instrument_hint,
                "InstrumentIdResolver"
            });
        }
        return finish_failure(CanonicalEventType::Unknown, false);
    }
    const InstrumentReference& instrument = *inst_res.instrument;

    // Step 8: Map source event action to CanonicalEventType
    const auto etype_res = EventTypeMapper::map_record(record, profile);
    for (const auto& w : etype_res.warnings) {
        result.warnings.push_back(w);
    }
    if (!etype_res.ok) {
        if (etype_res.error.has_value()) {
            result.errors.push_back(*etype_res.error);
        } else {
            result.errors.push_back(NormalizationError{
                NormalizationErrorCode::UNKNOWN_EVENT_TYPE,
                profile.fields.event_type_field,
                "Failed to map raw event type",
                record.raw_event_type,
                "EventTypeMapper"
            });
        }
        return finish_failure(CanonicalEventType::Unknown, false);
    }
    const CanonicalEventType event_type = etype_res.event_type;

    // Steps 9-13: Dispatch to canonical event mapper (side, price->ticks, qty->units, semantics)
    EventPayload payload;
    bool mapped_ok = false;

    switch (event_type) {
        case CanonicalEventType::AddOrder: {
            auto m = AddOrderMapper::map(record, instrument, profile);
            result.warnings.insert(result.warnings.end(), m.warnings.begin(), m.warnings.end());
            if (!m.ok) {
                result.errors.insert(result.errors.end(), m.errors.begin(), m.errors.end());
            } else {
                payload = std::move(m.event);
                mapped_ok = true;
            }
            break;
        }
        case CanonicalEventType::CancelOrder: {
            auto m = CancelOrderMapper::map(record, instrument, profile);
            result.warnings.insert(result.warnings.end(), m.warnings.begin(), m.warnings.end());
            if (!m.ok) {
                result.errors.insert(result.errors.end(), m.errors.begin(), m.errors.end());
            } else {
                payload = std::move(m.event);
                mapped_ok = true;
            }
            break;
        }
        case CanonicalEventType::ModifyOrder: {
            auto m = ModifyOrderMapper::map(record, instrument, profile);
            result.warnings.insert(result.warnings.end(), m.warnings.begin(), m.warnings.end());
            if (!m.ok) {
                result.errors.insert(result.errors.end(), m.errors.begin(), m.errors.end());
            } else {
                payload = std::move(m.event);
                mapped_ok = true;
            }
            break;
        }
        case CanonicalEventType::Trade: {
            auto m = TradeEventMapper::map(record, instrument, profile);
            result.warnings.insert(result.warnings.end(), m.warnings.begin(), m.warnings.end());
            if (!m.ok) {
                result.errors.insert(result.errors.end(), m.errors.begin(), m.errors.end());
            } else {
                payload = std::move(m.event);
                mapped_ok = true;
            }
            break;
        }
        case CanonicalEventType::DepthSnapshot: {
            auto m = DepthSnapshotMapper::map(record, instrument, profile);
            result.warnings.insert(result.warnings.end(), m.warnings.begin(), m.warnings.end());
            if (!m.ok) {
                result.errors.insert(result.errors.end(), m.errors.begin(), m.errors.end());
            } else {
                payload = std::move(m.event);
                mapped_ok = true;
            }
            break;
        }
        case CanonicalEventType::Unknown:
            result.errors.push_back(NormalizationError{
                NormalizationErrorCode::UNSUPPORTED_EVENT_TYPE,
                profile.fields.event_type_field,
                "CanonicalEventType::Unknown cannot be dispatched",
                record.raw_event_type,
                "EventNormalizationCoordinator"
            });
            break;
    }

    if (!mapped_ok) {
        return finish_failure(event_type, false);
    }

    // Step 14: Assemble canonical NormalizedMarketEvent with source, sequence, and normalization metadata
    NormalizedMarketEvent event;
    event.instrument_id = instrument.instrument_id;
    event.venue_id = instrument.venue_id;
    event.symbol = instrument.symbol;
    event.event_type = event_type;
    event.payload = std::move(payload);
    event.timestamps = timestamps;
    event.primary_event_time_ns = primary_ts_ns;

    event.source.source_id = record.source_id;
    event.source.provider_id = src_ctx.provider_id.empty() ? profile.provider_id : src_ctx.provider_id;
    event.source.feed_id = src_ctx.feed_id.empty() ? profile.feed_id : src_ctx.feed_id;
    event.source.source_instrument_id = record.source_instrument_id;
    event.source.raw_event_type = record.raw_event_type;
    event.source.source_record_index = record_index;
    event.source.raw_metadata = record.source_metadata;

    if (sequence_result != nullptr) {
        event.sequence = NormalizedSequenceMetadata::from_sequence_result(*sequence_result);
    } else {
        event.sequence.sequence_number = record.source_sequence;
    }

    event.event_id = build_deterministic_event_id(
        record.source_id, event.instrument_id, event_type, record_index,
        event.sequence.sequence_number);

    event.normalization.mapping_profile_id = profile.profile_id;
    event.normalization.mapping_profile_version = profile.version;
    event.normalization.instrument_metadata_version = instrument.metadata_version;
    event.normalization.normalizer_version = config_.normalizer_version;
    event.normalization.warnings = result.warnings;

    // Step 15: Verify all canonical invariants before emission
    const auto val_res = NormalizedEventValidator::validate(event, &instrument, &profile);
    if (!val_res.warnings.empty()) {
        result.warnings.insert(result.warnings.end(), val_res.warnings.begin(),
                               val_res.warnings.end());
        event.normalization.warnings = result.warnings;
    }
    if (!val_res.ok) {
        result.errors.insert(result.errors.end(), val_res.errors.begin(), val_res.errors.end());
        return finish_failure(event_type, false);
    }

    // Step 16: Record latency & metrics and return NormalizationResult
    const auto elapsed_ns = static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now() - start_tp)
            .count());
    event.normalization.normalization_latency_ns = elapsed_ns;

    result.status = result.warnings.empty() ? NormalizationStatus::Normalized
                                            : NormalizationStatus::Warning;
    result.event = std::move(event);

    metrics_.record_result(result, record.source_id, instrument.instrument_id, event_type,
                           elapsed_ns);
    record_diagnostic_if_needed(record, record_index, result);
    return result;
}

BatchNormalizationResult EventNormalizationCoordinator::normalize_batch(
    const std::vector<sources::RawMarketRecord>& records,
    const std::vector<validation::ValidationReport>* validation_reports,
    const std::vector<timestamps::NormalizedTimestampSet>& timestamps,
    const std::vector<sequence_integrity::SequenceIntegrityEventResult>* sequence_results,
    std::uint64_t starting_record_index) {
    BatchNormalizationResult batch;
    batch.results.reserve(records.size());
    batch.normalized_events.reserve(records.size());

    for (std::size_t i = 0; i < records.size(); ++i) {
        const validation::ValidationReport* vrep =
            (validation_reports != nullptr && i < validation_reports->size())
                ? &(*validation_reports)[i]
                : nullptr;
        const timestamps::NormalizedTimestampSet empty_ts{};
        const timestamps::NormalizedTimestampSet& ts =
            (i < timestamps.size()) ? timestamps[i] : empty_ts;
        const sequence_integrity::SequenceIntegrityEventResult* sres =
            (sequence_results != nullptr && i < sequence_results->size())
                ? &(*sequence_results)[i]
                : nullptr;

        auto res = normalize_record(records[i], vrep, ts, sres, starting_record_index + i);
        if (res.ok()) {
            ++batch.normalized_count;
            if (res.status == NormalizationStatus::Warning) {
                ++batch.warning_count;
            }
            batch.normalized_events.push_back(*res.event);
        } else {
            ++batch.failed_count;
        }
        batch.results.push_back(std::move(res));
    }

    return batch;
}

void EventNormalizationCoordinator::reset_metrics_and_diagnostics() {
    metrics_.reset();
    diagnostics_.clear();
}

} // namespace lob::ingestion::event_normalization
