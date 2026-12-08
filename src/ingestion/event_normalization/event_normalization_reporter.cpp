#include "ingestion/event_normalization/event_normalization_reporter.hpp"

#include <fstream>
#include <optional>

#if defined(LOB_HAS_PARQUET) && LOB_HAS_PARQUET
#include <arrow/api.h>
#include <arrow/io/api.h>
#include <parquet/arrow/writer.h>
#endif

namespace lob::ingestion::event_normalization {

namespace {

nlohmann::json price_level_to_json(const PriceLevel& lvl) {
    nlohmann::json j{
        {"price_ticks", lvl.price_ticks},
        {"quantity_units", lvl.quantity_units}
    };
    if (lvl.order_count.has_value()) {
        j["order_count"] = *lvl.order_count;
    }
    if (lvl.level_position.has_value()) {
        j["level_position"] = *lvl.level_position;
    }
    if (lvl.order_id.has_value()) {
        j["order_id"] = *lvl.order_id;
    }
    return j;
}

nlohmann::json error_to_json(const NormalizationError& err) {
    return nlohmann::json{
        {"code", to_string(err.code)},
        {"field", err.field},
        {"message", err.message},
        {"raw_value", err.raw_value},
        {"component", err.component}
    };
}

nlohmann::json warning_to_json(const NormalizationWarning& warn) {
    return nlohmann::json{
        {"code", warn.code},
        {"field", warn.field},
        {"message", warn.message},
        {"raw_value", warn.raw_value},
        {"component", warn.component}
    };
}

} // namespace

nlohmann::json EventNormalizationReporter::payload_to_json(
    CanonicalEventType event_type,
    const EventPayload& payload) {
    switch (event_type) {
        case CanonicalEventType::AddOrder: {
            const auto& ev = std::get<AddOrderEvent>(payload);
            nlohmann::json j{
                {"order_id", ev.order_id},
                {"side", to_string(ev.side)},
                {"price_ticks", ev.price_ticks},
                {"quantity_units", ev.quantity_units},
                {"is_aggregate", ev.is_aggregate}
            };
            if (ev.order_type.has_value()) j["order_type"] = *ev.order_type;
            if (ev.time_in_force.has_value()) j["time_in_force"] = *ev.time_in_force;
            return j;
        }
        case CanonicalEventType::CancelOrder: {
            const auto& ev = std::get<CancelOrderEvent>(payload);
            nlohmann::json j{
                {"side", to_string(ev.side)},
                {"semantics", to_string(ev.semantics)}
            };
            if (ev.order_id.has_value()) j["order_id"] = *ev.order_id;
            if (ev.price_ticks.has_value()) j["price_ticks"] = *ev.price_ticks;
            if (ev.canceled_quantity_units.has_value()) {
                j["canceled_quantity_units"] = *ev.canceled_quantity_units;
            }
            if (ev.remaining_quantity_units.has_value()) {
                j["remaining_quantity_units"] = *ev.remaining_quantity_units;
            }
            return j;
        }
        case CanonicalEventType::ModifyOrder: {
            const auto& ev = std::get<ModifyOrderEvent>(payload);
            nlohmann::json j{
                {"order_id", ev.order_id},
                {"side", to_string(ev.side)},
                {"modification_type", to_string(ev.modification_type)},
                {"semantics", to_string(ev.semantics)}
            };
            if (ev.new_price_ticks.has_value()) j["new_price_ticks"] = *ev.new_price_ticks;
            if (ev.new_quantity_units.has_value()) j["new_quantity_units"] = *ev.new_quantity_units;
            if (ev.previous_price_ticks.has_value()) {
                j["previous_price_ticks"] = *ev.previous_price_ticks;
            }
            if (ev.previous_quantity_units.has_value()) {
                j["previous_quantity_units"] = *ev.previous_quantity_units;
            }
            if (ev.new_order_id.has_value()) j["new_order_id"] = *ev.new_order_id;
            return j;
        }
        case CanonicalEventType::Trade: {
            const auto& ev = std::get<TradeEvent>(payload);
            nlohmann::json j{
                {"price_ticks", ev.price_ticks},
                {"quantity_units", ev.quantity_units},
                {"aggressor_side", to_string(ev.aggressor_side)},
                {"condition", to_string(ev.condition)},
                {"is_correction_or_cancellation", ev.is_correction_or_cancellation}
            };
            if (ev.trade_id.has_value()) j["trade_id"] = *ev.trade_id;
            if (ev.maker_order_id.has_value()) j["maker_order_id"] = *ev.maker_order_id;
            if (ev.taker_order_id.has_value()) j["taker_order_id"] = *ev.taker_order_id;
            if (ev.buy_order_id.has_value()) j["buy_order_id"] = *ev.buy_order_id;
            if (ev.sell_order_id.has_value()) j["sell_order_id"] = *ev.sell_order_id;
            if (ev.original_trade_id.has_value()) j["original_trade_id"] = *ev.original_trade_id;
            return j;
        }
        case CanonicalEventType::DepthSnapshot: {
            const auto& ev = std::get<DepthSnapshotEvent>(payload);
            nlohmann::json bids = nlohmann::json::array();
            for (const auto& lvl : ev.bids) {
                bids.push_back(price_level_to_json(lvl));
            }
            nlohmann::json asks = nlohmann::json::array();
            for (const auto& lvl : ev.asks) {
                asks.push_back(price_level_to_json(lvl));
            }
            nlohmann::json j{
                {"snapshot_type", to_string(ev.snapshot_type)},
                {"completeness", to_string(ev.completeness)},
                {"is_l3", ev.is_l3},
                {"bids", bids},
                {"asks", asks}
            };
            if (ev.snapshot_sequence.has_value()) j["snapshot_sequence"] = *ev.snapshot_sequence;
            if (ev.depth_levels.has_value()) j["depth_levels"] = *ev.depth_levels;
            return j;
        }
        case CanonicalEventType::Unknown:
            break;
    }
    return nlohmann::json::object();
}

nlohmann::json EventNormalizationReporter::event_to_json(const NormalizedMarketEvent& event) {
    nlohmann::json ts_j = nlohmann::json::object();
    if (event.timestamps.exchange_timestamp.valid &&
        event.timestamps.exchange_timestamp.epoch_nanoseconds.has_value()) {
        ts_j["exchange_timestamp_ns"] = *event.timestamps.exchange_timestamp.epoch_nanoseconds;
    }
    if (event.timestamps.receive_timestamp.valid &&
        event.timestamps.receive_timestamp.epoch_nanoseconds.has_value()) {
        ts_j["receive_timestamp_ns"] = *event.timestamps.receive_timestamp.epoch_nanoseconds;
    }
    if (event.timestamps.ingestion_timestamp.valid &&
        event.timestamps.ingestion_timestamp.epoch_nanoseconds.has_value()) {
        ts_j["ingestion_timestamp_ns"] = *event.timestamps.ingestion_timestamp.epoch_nanoseconds;
    }

    nlohmann::json seq_j{
        {"scope_id", event.sequence.scope_id},
        {"ordering", sequence_integrity::to_string(event.sequence.ordering)},
        {"continuity_state", sequence_integrity::to_string(event.sequence.continuity_state)},
        {"disposition", sequence_integrity::to_string(event.sequence.disposition)},
        {"has_gap", event.sequence.has_gap},
        {"is_out_of_order", event.sequence.is_out_of_order},
        {"is_duplicate", event.sequence.is_duplicate},
        {"payload_fingerprint", event.sequence.payload_fingerprint}
    };
    if (event.sequence.sequence_number.has_value()) {
        seq_j["sequence_number"] = *event.sequence.sequence_number;
    }

    nlohmann::json warnings_j = nlohmann::json::array();
    for (const auto& w : event.normalization.warnings) {
        warnings_j.push_back(warning_to_json(w));
    }

    nlohmann::json j{
        {"record_type", "normalized_event"},
        {"event_id", event.event_id},
        {"instrument_id", event.instrument_id},
        {"venue_id", event.venue_id},
        {"symbol", event.symbol},
        {"event_type", to_string(event.event_type)},
        {"payload", payload_to_json(event.event_type, event.payload)},
        {"timestamps", ts_j},
        {"source", {
            {"source_id", event.source.source_id},
            {"provider_id", event.source.provider_id},
            {"feed_id", event.source.feed_id},
            {"source_instrument_id", event.source.source_instrument_id},
            {"raw_event_type", event.source.raw_event_type},
            {"source_record_index", event.source.source_record_index}
        }},
        {"sequence", seq_j},
        {"normalization", {
            {"mapping_profile_id", event.normalization.mapping_profile_id},
            {"mapping_profile_version", event.normalization.mapping_profile_version},
            {"instrument_metadata_version", event.normalization.instrument_metadata_version},
            {"normalizer_version", event.normalization.normalizer_version},
            {"normalization_latency_ns", event.normalization.normalization_latency_ns},
            {"warnings", warnings_j}
        }}
    };
    if (event.primary_event_time_ns.has_value()) {
        j["primary_event_time_ns"] = *event.primary_event_time_ns;
    }
    return j;
}

nlohmann::json EventNormalizationReporter::diagnostic_to_json(
    const NormalizationDiagnosticEntry& entry) {
    nlohmann::json errs = nlohmann::json::array();
    for (const auto& e : entry.errors) {
        errs.push_back(error_to_json(e));
    }
    nlohmann::json warns = nlohmann::json::array();
    for (const auto& w : entry.warnings) {
        warns.push_back(warning_to_json(w));
    }
    return nlohmann::json{
        {"record_type", "normalization_diagnostic"},
        {"record_index", entry.record_index},
        {"source_id", entry.source_id},
        {"raw_instrument_id", entry.raw_instrument_id},
        {"raw_event_type", entry.raw_event_type},
        {"status", to_string(entry.status)},
        {"errors", errs},
        {"warnings", warns}
    };
}

sources::Result<std::size_t> EventNormalizationReporter::export_events_jsonl(
    const std::string& output_path,
    const std::vector<NormalizedMarketEvent>& events) const {
    std::ofstream out(output_path, std::ios::out | std::ios::trunc);
    if (!out.is_open()) {
        return sources::Result<std::size_t>::failure(sources::SourceError{
            "NORM_REPORT_IO_ERROR",
            sources::ErrorCategory::FileAccess,
            sources::ErrorSeverity::FatalSource,
            "event_normalization_reporter",
            output_path,
            std::nullopt,
            std::nullopt,
            "Failed to open normalized events JSONL output file: " + output_path
        });
    }

    std::size_t lines = 0;
    for (const auto& ev : events) {
        out << event_to_json(ev).dump() << '\n';
        ++lines;
    }

    if (!out.good()) {
        return sources::Result<std::size_t>::failure(sources::SourceError{
            "NORM_REPORT_WRITE_ERROR",
            sources::ErrorCategory::FileAccess,
            sources::ErrorSeverity::FatalSource,
            "event_normalization_reporter",
            output_path,
            std::nullopt,
            std::nullopt,
            "Failed while writing normalized events JSONL file: " + output_path
        });
    }
    return sources::Result<std::size_t>::success(lines);
}

sources::Result<std::size_t> EventNormalizationReporter::export_diagnostics_jsonl(
    const std::string& output_path,
    const std::vector<NormalizationDiagnosticEntry>& diagnostics,
    const nlohmann::json& metrics_json) const {
    std::ofstream out(output_path, std::ios::out | std::ios::trunc);
    if (!out.is_open()) {
        return sources::Result<std::size_t>::failure(sources::SourceError{
            "NORM_DIAG_IO_ERROR",
            sources::ErrorCategory::FileAccess,
            sources::ErrorSeverity::FatalSource,
            "event_normalization_reporter",
            output_path,
            std::nullopt,
            std::nullopt,
            "Failed to open diagnostics JSONL output file: " + output_path
        });
    }

    std::size_t lines = 0;
    nlohmann::json summary_line{
        {"record_type", "metrics_summary"},
        {"metrics", metrics_json}
    };
    out << summary_line.dump() << '\n';
    ++lines;

    for (const auto& entry : diagnostics) {
        out << diagnostic_to_json(entry).dump() << '\n';
        ++lines;
    }

    if (!out.good()) {
        return sources::Result<std::size_t>::failure(sources::SourceError{
            "NORM_DIAG_WRITE_ERROR",
            sources::ErrorCategory::FileAccess,
            sources::ErrorSeverity::FatalSource,
            "event_normalization_reporter",
            output_path,
            std::nullopt,
            std::nullopt,
            "Failed while writing diagnostics JSONL file: " + output_path
        });
    }
    return sources::Result<std::size_t>::success(lines);
}

sources::Result<std::size_t> EventNormalizationReporter::export_events_parquet(
    const std::string& output_path,
    const std::vector<NormalizedMarketEvent>& events) const {
#if defined(LOB_HAS_PARQUET) && LOB_HAS_PARQUET
    arrow::StringBuilder event_id_b;
    arrow::StringBuilder instrument_id_b;
    arrow::StringBuilder venue_id_b;
    arrow::StringBuilder symbol_b;
    arrow::StringBuilder event_type_b;
    arrow::Int64Builder primary_ts_b;
    arrow::Int64Builder exchange_ts_b;
    arrow::Int64Builder receive_ts_b;
    arrow::Int64Builder ingestion_ts_b;
    arrow::UInt64Builder sequence_b;
    arrow::StringBuilder side_b;
    arrow::StringBuilder order_id_b;
    arrow::Int64Builder price_ticks_b;
    arrow::Int64Builder quantity_units_b;
    arrow::StringBuilder source_id_b;
    arrow::StringBuilder profile_id_b;
    arrow::StringBuilder instrument_ver_b;
    arrow::StringBuilder payload_json_b;

    auto make_err = [&](const std::string& code, const std::string& msg) {
        return sources::Result<std::size_t>::failure(sources::SourceError{
            code,
            sources::ErrorCategory::Internal,
            sources::ErrorSeverity::FatalSource,
            "event_normalization_reporter",
            output_path,
            std::nullopt,
            std::nullopt,
            msg
        });
    };

    for (const auto& ev : events) {
        auto st = event_id_b.Append(ev.event_id);
        if (st.ok()) st = instrument_id_b.Append(ev.instrument_id);
        if (st.ok()) st = venue_id_b.Append(ev.venue_id);
        if (st.ok()) st = symbol_b.Append(ev.symbol);
        if (st.ok()) st = event_type_b.Append(to_string(ev.event_type));

        if (st.ok()) {
            st = ev.primary_event_time_ns.has_value()
                     ? primary_ts_b.Append(*ev.primary_event_time_ns)
                     : primary_ts_b.AppendNull();
        }
        if (st.ok()) {
            st = (ev.timestamps.exchange_timestamp.valid &&
                  ev.timestamps.exchange_timestamp.epoch_nanoseconds.has_value())
                     ? exchange_ts_b.Append(*ev.timestamps.exchange_timestamp.epoch_nanoseconds)
                     : exchange_ts_b.AppendNull();
        }
        if (st.ok()) {
            st = (ev.timestamps.receive_timestamp.valid &&
                  ev.timestamps.receive_timestamp.epoch_nanoseconds.has_value())
                     ? receive_ts_b.Append(*ev.timestamps.receive_timestamp.epoch_nanoseconds)
                     : receive_ts_b.AppendNull();
        }
        if (st.ok()) {
            st = (ev.timestamps.ingestion_timestamp.valid &&
                  ev.timestamps.ingestion_timestamp.epoch_nanoseconds.has_value())
                     ? ingestion_ts_b.Append(*ev.timestamps.ingestion_timestamp.epoch_nanoseconds)
                     : ingestion_ts_b.AppendNull();
        }
        if (st.ok()) {
            st = ev.sequence.sequence_number.has_value()
                     ? sequence_b.Append(*ev.sequence.sequence_number)
                     : sequence_b.AppendNull();
        }

        std::optional<std::string> side_str;
        std::optional<std::string> order_id_str;
        std::optional<std::int64_t> price_ticks;
        std::optional<std::int64_t> quantity_units;

        switch (ev.event_type) {
            case CanonicalEventType::AddOrder: {
                const auto& p = std::get<AddOrderEvent>(ev.payload);
                side_str = to_string(p.side);
                order_id_str = p.order_id;
                price_ticks = p.price_ticks;
                quantity_units = p.quantity_units;
                break;
            }
            case CanonicalEventType::CancelOrder: {
                const auto& p = std::get<CancelOrderEvent>(ev.payload);
                side_str = to_string(p.side);
                order_id_str = p.order_id;
                price_ticks = p.price_ticks;
                quantity_units = p.canceled_quantity_units;
                break;
            }
            case CanonicalEventType::ModifyOrder: {
                const auto& p = std::get<ModifyOrderEvent>(ev.payload);
                side_str = to_string(p.side);
                order_id_str = p.order_id;
                price_ticks = p.new_price_ticks;
                quantity_units = p.new_quantity_units;
                break;
            }
            case CanonicalEventType::Trade: {
                const auto& p = std::get<TradeEvent>(ev.payload);
                side_str = to_string(p.aggressor_side);
                order_id_str = p.trade_id;
                price_ticks = p.price_ticks;
                quantity_units = p.quantity_units;
                break;
            }
            case CanonicalEventType::DepthSnapshot: {
                const auto& p = std::get<DepthSnapshotEvent>(ev.payload);
                if (!p.bids.empty()) {
                    price_ticks = p.bids.front().price_ticks;
                    quantity_units = p.bids.front().quantity_units;
                } else if (!p.asks.empty()) {
                    price_ticks = p.asks.front().price_ticks;
                    quantity_units = p.asks.front().quantity_units;
                }
                break;
            }
            case CanonicalEventType::Unknown:
                break;
        }

        if (st.ok()) st = side_str.has_value() ? side_b.Append(*side_str) : side_b.AppendNull();
        if (st.ok()) {
            st = order_id_str.has_value() ? order_id_b.Append(*order_id_str)
                                          : order_id_b.AppendNull();
        }
        if (st.ok()) {
            st = price_ticks.has_value() ? price_ticks_b.Append(*price_ticks)
                                         : price_ticks_b.AppendNull();
        }
        if (st.ok()) {
            st = quantity_units.has_value() ? quantity_units_b.Append(*quantity_units)
                                            : quantity_units_b.AppendNull();
        }
        if (st.ok()) st = source_id_b.Append(ev.source.source_id);
        if (st.ok()) st = profile_id_b.Append(ev.normalization.mapping_profile_id);
        if (st.ok()) st = instrument_ver_b.Append(ev.normalization.instrument_metadata_version);
        if (st.ok()) st = payload_json_b.Append(payload_to_json(ev.event_type, ev.payload).dump());

        if (!st.ok()) {
            return make_err("NORM_PARQUET_BUILD_ERROR", st.ToString());
        }
    }

    std::shared_ptr<arrow::Array> c_event_id, c_inst_id, c_venue, c_symbol, c_etype;
    std::shared_ptr<arrow::Array> c_pts, c_ets, c_rts, c_its, c_seq;
    std::shared_ptr<arrow::Array> c_side, c_oid, c_price, c_qty;
    std::shared_ptr<arrow::Array> c_src, c_prof, c_iver, c_payload;

    (void)event_id_b.Finish(&c_event_id);
    (void)instrument_id_b.Finish(&c_inst_id);
    (void)venue_id_b.Finish(&c_venue);
    (void)symbol_b.Finish(&c_symbol);
    (void)event_type_b.Finish(&c_etype);
    (void)primary_ts_b.Finish(&c_pts);
    (void)exchange_ts_b.Finish(&c_ets);
    (void)receive_ts_b.Finish(&c_rts);
    (void)ingestion_ts_b.Finish(&c_its);
    (void)sequence_b.Finish(&c_seq);
    (void)side_b.Finish(&c_side);
    (void)order_id_b.Finish(&c_oid);
    (void)price_ticks_b.Finish(&c_price);
    (void)quantity_units_b.Finish(&c_qty);
    (void)source_id_b.Finish(&c_src);
    (void)profile_id_b.Finish(&c_prof);
    (void)instrument_ver_b.Finish(&c_iver);
    (void)payload_json_b.Finish(&c_payload);

    auto schema = arrow::schema({
        arrow::field("event_id", arrow::utf8()),
        arrow::field("instrument_id", arrow::utf8()),
        arrow::field("venue_id", arrow::utf8()),
        arrow::field("symbol", arrow::utf8()),
        arrow::field("event_type", arrow::utf8()),
        arrow::field("primary_event_time_ns", arrow::int64()),
        arrow::field("exchange_timestamp_ns", arrow::int64()),
        arrow::field("receive_timestamp_ns", arrow::int64()),
        arrow::field("ingestion_timestamp_ns", arrow::int64()),
        arrow::field("sequence_number", arrow::uint64()),
        arrow::field("side", arrow::utf8()),
        arrow::field("order_id", arrow::utf8()),
        arrow::field("price_ticks", arrow::int64()),
        arrow::field("quantity_units", arrow::int64()),
        arrow::field("source_id", arrow::utf8()),
        arrow::field("mapping_profile_id", arrow::utf8()),
        arrow::field("instrument_metadata_version", arrow::utf8()),
        arrow::field("payload_json", arrow::utf8())
    });

    auto table = arrow::Table::Make(schema, {
        c_event_id, c_inst_id, c_venue, c_symbol, c_etype,
        c_pts, c_ets, c_rts, c_its, c_seq,
        c_side, c_oid, c_price, c_qty,
        c_src, c_prof, c_iver, c_payload
    });

    auto outfile_res = arrow::io::FileOutputStream::Open(output_path);
    if (!outfile_res.ok()) {
        return sources::Result<std::size_t>::failure(sources::SourceError{
            "NORM_PARQUET_IO_ERROR",
            sources::ErrorCategory::FileAccess,
            sources::ErrorSeverity::FatalSource,
            "event_normalization_reporter",
            output_path,
            std::nullopt,
            std::nullopt,
            outfile_res.status().ToString()
        });
    }

    auto write_st = parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), *outfile_res, 1024);
    if (!write_st.ok()) {
        return sources::Result<std::size_t>::failure(sources::SourceError{
            "NORM_PARQUET_WRITE_ERROR",
            sources::ErrorCategory::FileAccess,
            sources::ErrorSeverity::FatalSource,
            "event_normalization_reporter",
            output_path,
            std::nullopt,
            std::nullopt,
            write_st.ToString()
        });
    }

    return sources::Result<std::size_t>::success(events.size());
#else
    (void)events;
    return sources::Result<std::size_t>::failure(sources::SourceError{
        "NORM_PARQUET_DISABLED",
        sources::ErrorCategory::Configuration,
        sources::ErrorSeverity::ConfigurationIntervention,
        "event_normalization_reporter",
        output_path,
        std::nullopt,
        std::nullopt,
        "Parquet export requires building with -DLOB_ENABLE_PARQUET=ON (LOB_HAS_PARQUET=1)"
    });
#endif
}

} // namespace lob::ingestion::event_normalization
