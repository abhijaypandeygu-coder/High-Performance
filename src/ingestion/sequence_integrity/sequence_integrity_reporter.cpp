#include "ingestion/sequence_integrity/sequence_integrity_reporter.hpp"

#include <fstream>
#include <utility>

#if defined(LOB_HAS_PARQUET) && LOB_HAS_PARQUET
#include <arrow/api.h>
#include <arrow/io/api.h>
#include <parquet/arrow/writer.h>
#endif

namespace lob::ingestion::sequence_integrity {

nlohmann::json SequenceIntegrityReporter::anomaly_to_json(const SequenceAnomaly& anomaly) {
    nlohmann::json j{
        {"record_type", "anomaly"},
        {"anomaly_id", anomaly.anomaly_id},
        {"code", anomaly.code},
        {"type", to_string(anomaly.type)},
        {"severity", to_string(anomaly.severity)},
        {"scope_id", anomaly.scope_id},
        {"record_index", anomaly.record_index},
        {"message", anomaly.message}
    };
    if (anomaly.observed_sequence.has_value()) {
        j["observed_sequence"] = *anomaly.observed_sequence;
    }
    if (anomaly.expected_sequence.has_value()) {
        j["expected_sequence"] = *anomaly.expected_sequence;
    }
    if (anomaly.timestamp_ns.has_value()) {
        j["timestamp_ns"] = *anomaly.timestamp_ns;
    }
    return j;
}

nlohmann::json SequenceIntegrityReporter::gap_to_json(const SequenceGap& gap) {
    nlohmann::json j{
        {"record_type", "gap"},
        {"gap_id", gap.gap_id},
        {"scope_id", gap.scope_id},
        {"expected_start_sequence", gap.expected_start_sequence},
        {"observed_sequence", gap.observed_sequence},
        {"missing_count", gap.missing_count},
        {"classification", to_string(gap.classification)},
        {"status", to_string(gap.status)},
        {"severity", to_string(gap.severity)},
        {"detected_at_record_index", gap.detected_at_record_index},
        {"notes", gap.notes}
    };
    if (gap.detected_at_timestamp_ns.has_value()) {
        j["detected_at_timestamp_ns"] = *gap.detected_at_timestamp_ns;
    }
    if (gap.closed_at_timestamp_ns.has_value()) {
        j["closed_at_timestamp_ns"] = *gap.closed_at_timestamp_ns;
    }
    return j;
}

nlohmann::json SequenceIntegrityReporter::recovery_audit_to_json(const RecoveryAuditEntry& entry) {
    nlohmann::json j{
        {"record_type", "recovery_audit"},
        {"audit_index", entry.audit_index},
        {"marker_id", entry.marker.marker_id},
        {"scope_id", entry.marker.scope_id},
        {"marker_type", to_string(entry.marker.type)},
        {"marker_status", to_string(entry.marker.status)},
        {"verified", entry.verified},
        {"verification_method", to_string(entry.verification_method)},
        {"recovered_gap_ids", entry.recovered_gap_ids},
        {"partially_recovered_gap_ids", entry.partially_recovered_gap_ids},
        {"resulting_scope_status", to_string(entry.resulting_scope_status)},
        {"reason", entry.marker.reason},
        {"verification_note", entry.verification_note}
    };
    if (entry.marker.sequence_number.has_value()) {
        j["sequence_number"] = *entry.marker.sequence_number;
    }
    if (entry.marker.timestamp_ns.has_value()) {
        j["timestamp_ns"] = *entry.marker.timestamp_ns;
    }
    return j;
}

nlohmann::json SequenceIntegrityReporter::interval_to_json(const TrackedIncompleteInterval& tracked) {
    const auto& iv = tracked.interval;
    const auto& ts = tracked.timestamps;
    nlohmann::json j{
        {"record_type", "incomplete_interval"},
        {"interval_id", iv.interval_id},
        {"scope_id", iv.scope_id},
        {"start_sequence", iv.start_sequence},
        {"end_sequence", iv.end_sequence},
        {"missing_count", iv.missing_count},
        {"recovered_count", iv.recovered_count},
        {"status", to_string(iv.status)},
        {"related_gap_id", iv.related_gap_id},
        {"notes", iv.notes}
    };
    if (const auto d = ts.exchange_duration_ns(); d.has_value()) {
        j["exchange_duration_ns"] = *d;
    }
    if (const auto d = ts.receive_duration_ns(); d.has_value()) {
        j["receive_duration_ns"] = *d;
    }
    if (const auto d = ts.ingestion_duration_ns(); d.has_value()) {
        j["ingestion_duration_ns"] = *d;
    }
    return j;
}

nlohmann::json SequenceIntegrityReporter::continuity_to_json(const ContinuitySummary& summary) {
    nlohmann::json j{
        {"record_type", "continuity_summary"},
        {"scope_id", summary.scope_id},
        {"current_state", to_string(summary.current_state)},
        {"previous_state", to_string(summary.previous_state)},
        {"total_events", summary.total_events},
        {"in_order_events", summary.in_order_events},
        {"gap_events", summary.gap_events},
        {"out_of_order_events", summary.out_of_order_events},
        {"duplicate_events", summary.duplicate_events},
        {"invalid_events", summary.invalid_events},
        {"recovery_transitions", summary.recovery_transitions},
        {"state_transitions", summary.state_transitions}
    };
    if (summary.first_sequence.has_value()) {
        j["first_sequence"] = *summary.first_sequence;
    }
    if (summary.last_sequence.has_value()) {
        j["last_sequence"] = *summary.last_sequence;
    }
    return j;
}

sources::Result<std::size_t> SequenceIntegrityReporter::export_jsonl(
    const std::string& output_path,
    const SequenceIntegrityReportBundle& bundle) const {
    std::ofstream out(output_path, std::ios::out | std::ios::trunc);
    if (!out.is_open()) {
        return sources::Result<std::size_t>::failure(sources::SourceError{
            "SEQ_REPORT_IO_ERROR",
            sources::ErrorCategory::FileAccess,
            sources::ErrorSeverity::FatalSource,
            "sequence_integrity_reporter",
            output_path,
            std::nullopt,
            std::nullopt,
            "Failed to open JSONL report output file: " + output_path
        });
    }

    std::size_t lines = 0;

    // 1. Metrics summary line
    nlohmann::json metrics_line{
        {"record_type", "metrics_summary"},
        {"metrics", bundle.metrics_json}
    };
    out << metrics_line.dump() << '\n';
    ++lines;

    // 2. Continuity summaries
    for (const auto& summary : bundle.continuity_summaries) {
        out << continuity_to_json(summary).dump() << '\n';
        ++lines;
    }

    // 3. Gaps
    for (const auto& gap : bundle.gaps) {
        out << gap_to_json(gap).dump() << '\n';
        ++lines;
    }

    // 4. Incomplete intervals
    for (const auto& iv : bundle.intervals) {
        out << interval_to_json(iv).dump() << '\n';
        ++lines;
    }

    // 5. Recovery audit entries
    for (const auto& entry : bundle.recovery_audit) {
        out << recovery_audit_to_json(entry).dump() << '\n';
        ++lines;
    }

    // 6. Anomalies
    for (const auto& anomaly : bundle.anomalies) {
        out << anomaly_to_json(anomaly).dump() << '\n';
        ++lines;
    }

    if (!out.good()) {
        return sources::Result<std::size_t>::failure(sources::SourceError{
            "SEQ_REPORT_WRITE_ERROR",
            sources::ErrorCategory::FileAccess,
            sources::ErrorSeverity::FatalSource,
            "sequence_integrity_reporter",
            output_path,
            std::nullopt,
            std::nullopt,
            "Failed while writing JSONL report output file: " + output_path
        });
    }

    return sources::Result<std::size_t>::success(lines);
}

sources::Result<std::size_t> SequenceIntegrityReporter::export_parquet(
    const std::string& output_path,
    const SequenceIntegrityReportBundle& bundle) const {
#if defined(LOB_HAS_PARQUET) && LOB_HAS_PARQUET
    arrow::StringBuilder record_type_builder;
    arrow::StringBuilder scope_id_builder;
    arrow::StringBuilder code_or_status_builder;
    arrow::StringBuilder payload_json_builder;

    auto append_row = [&](const std::string& rtype,
                          const std::string& scope,
                          const std::string& status,
                          const std::string& payload) -> arrow::Status {
        ARROW_RETURN_NOT_OK(record_type_builder.Append(rtype));
        ARROW_RETURN_NOT_OK(scope_id_builder.Append(scope));
        ARROW_RETURN_NOT_OK(code_or_status_builder.Append(status));
        ARROW_RETURN_NOT_OK(payload_json_builder.Append(payload));
        return arrow::Status::OK();
    };

    std::size_t rows = 0;
    for (const auto& anomaly : bundle.anomalies) {
        auto st = append_row("anomaly", anomaly.scope_id, anomaly.code, anomaly_to_json(anomaly).dump());
        if (!st.ok()) {
            return sources::Result<std::size_t>::failure(sources::SourceError{
                "SEQ_PARQUET_BUILD_ERROR", sources::ErrorCategory::Internal,
                sources::ErrorSeverity::FatalSource, "sequence_integrity_reporter",
                output_path, std::nullopt, std::nullopt, st.ToString()
            });
        }
        ++rows;
    }
    for (const auto& gap : bundle.gaps) {
        auto st = append_row("gap", gap.scope_id, to_string(gap.status), gap_to_json(gap).dump());
        if (!st.ok()) {
            return sources::Result<std::size_t>::failure(sources::SourceError{
                "SEQ_PARQUET_BUILD_ERROR", sources::ErrorCategory::Internal,
                sources::ErrorSeverity::FatalSource, "sequence_integrity_reporter",
                output_path, std::nullopt, std::nullopt, st.ToString()
            });
        }
        ++rows;
    }
    for (const auto& iv : bundle.intervals) {
        auto st = append_row("incomplete_interval", iv.interval.scope_id,
                             to_string(iv.interval.status), interval_to_json(iv).dump());
        if (!st.ok()) {
            return sources::Result<std::size_t>::failure(sources::SourceError{
                "SEQ_PARQUET_BUILD_ERROR", sources::ErrorCategory::Internal,
                sources::ErrorSeverity::FatalSource, "sequence_integrity_reporter",
                output_path, std::nullopt, std::nullopt, st.ToString()
            });
        }
        ++rows;
    }

    std::shared_ptr<arrow::Array> col_type, col_scope, col_status, col_payload;
    (void)record_type_builder.Finish(&col_type);
    (void)scope_id_builder.Finish(&col_scope);
    (void)code_or_status_builder.Finish(&col_status);
    (void)payload_json_builder.Finish(&col_payload);

    auto schema = arrow::schema({
        arrow::field("record_type", arrow::utf8()),
        arrow::field("scope_id", arrow::utf8()),
        arrow::field("code_or_status", arrow::utf8()),
        arrow::field("payload_json", arrow::utf8())
    });
    auto table = arrow::Table::Make(schema, {col_type, col_scope, col_status, col_payload});
    auto outfile_res = arrow::io::FileOutputStream::Open(output_path);
    if (!outfile_res.ok()) {
        return sources::Result<std::size_t>::failure(sources::SourceError{
            "SEQ_PARQUET_IO_ERROR", sources::ErrorCategory::FileAccess,
            sources::ErrorSeverity::FatalSource, "sequence_integrity_reporter",
            output_path, std::nullopt, std::nullopt, outfile_res.status().ToString()
        });
    }
    auto write_st = parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), *outfile_res, 1024);
    if (!write_st.ok()) {
        return sources::Result<std::size_t>::failure(sources::SourceError{
            "SEQ_PARQUET_WRITE_ERROR", sources::ErrorCategory::FileAccess,
            sources::ErrorSeverity::FatalSource, "sequence_integrity_reporter",
            output_path, std::nullopt, std::nullopt, write_st.ToString()
        });
    }
    return sources::Result<std::size_t>::success(rows);
#else
    (void)bundle;
    return sources::Result<std::size_t>::failure(sources::SourceError{
        "SEQ_PARQUET_DISABLED",
        sources::ErrorCategory::Configuration,
        sources::ErrorSeverity::ConfigurationIntervention,
        "sequence_integrity_reporter",
        output_path,
        std::nullopt,
        std::nullopt,
        "Parquet export requires building with -DLOB_ENABLE_PARQUET=ON (LOB_HAS_PARQUET=1)"
    });
#endif
}

} // namespace lob::ingestion::sequence_integrity
