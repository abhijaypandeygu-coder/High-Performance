#include "matching_engine/trade_generation/trade_generator.hpp"

namespace lob::matching_engine::trade_generation {

TradeGenerator::TradeGenerator(
    std::string replay_run_id,
    ITradeEventSink* event_sink,
    bool allow_zero_timestamp)
    : replay_run_id_(replay_run_id),
      event_sink_(event_sink),
      allow_zero_timestamp_(allow_zero_timestamp),
      allocator_(replay_run_id, 1) {}

TradeCreationResult TradeGenerator::generate_trade(const fill_accounting::FillRecord& fill) {
    TradeCreationResult res;
    res.fill_id = fill.fill_id;

    if (fill.fill_id == 0) {
        res.error = TradeValidationError::InvalidFillId;
        res.message = "Fill ID must be non-zero";
        return res;
    }
    if (by_fill_id_.find(fill.fill_id) != by_fill_id_.end()) {
        res.error = TradeValidationError::DuplicateFill;
        res.duplicate_detected = true;
        res.trade_id = trades_[by_fill_id_.at(fill.fill_id)].trade_id;
        res.message = "Duplicate fill_id; trade already committed";
        return res;
    }
    if (fill.resting_order_id == 0 || fill.incoming_order_id == 0) {
        res.error = TradeValidationError::InvalidOrderIds;
        res.message = "Maker and taker order IDs must be non-zero";
        return res;
    }
    if (fill.resting_order_id == fill.incoming_order_id) {
        res.error = TradeValidationError::SameMakerAndTaker;
        res.message = "Maker and taker order IDs cannot be identical";
        return res;
    }
    if (fill.instrument_id.empty()) {
        res.error = TradeValidationError::InstrumentMismatch;
        res.message = "Instrument ID is required";
        return res;
    }
    if (fill.execution_quantity == 0) {
        res.error = TradeValidationError::InvalidQuantity;
        res.message = "Execution quantity must be positive";
        return res;
    }
    if (!allow_zero_timestamp_ && fill.simulation_timestamp_ns <= 0) {
        res.error = TradeValidationError::MissingTimestamp;
        res.message = "Simulation timestamp is required";
        return res;
    }

    auto id_opt = allocator_.allocate(fill.instrument_id);
    if (!id_opt.has_value()) {
        res.error = TradeValidationError::SequenceExhausted;
        res.message = "Trade sequence allocator exhausted";
        return res;
    }

    const auto taker_side = fill.side;
    const auto maker_side = (taker_side == order_book::sides::BookSide::Bid)
        ? order_book::sides::BookSide::Ask
        : order_book::sides::BookSide::Bid;

    TradeRecord rec;
    rec.trade_id = id_opt->trade_id;
    rec.trade_sequence = id_opt->sequence;
    rec.fill_id = fill.fill_id;
    rec.maker_order_id = fill.resting_order_id;
    rec.taker_order_id = fill.incoming_order_id;
    rec.maker_side = maker_side;
    rec.taker_side = taker_side;
    rec.instrument_id = fill.instrument_id;
    rec.execution_price_ticks = fill.execution_price_ticks;
    rec.execution_quantity = fill.execution_quantity;
    rec.execution_notional = static_cast<__int128>(fill.execution_price_ticks) *
                             static_cast<__int128>(fill.execution_quantity);
    rec.simulation_timestamp_ns = fill.simulation_timestamp_ns;
    rec.matching_sequence = fill.execution_sequence;
    rec.replay_run_id = replay_run_id_;

    const std::size_t idx = trades_.size();
    trades_.push_back(rec);
    by_trade_id_.emplace(rec.trade_id, idx);
    by_fill_id_.emplace(rec.fill_id, idx);
    by_maker_[rec.maker_order_id].push_back(idx);
    by_taker_[rec.taker_order_id].push_back(idx);
    by_instrument_[rec.instrument_id].push_back(idx);

    PublicationStatus pub_status = PublicationStatus::Published;
    if (event_sink_ != nullptr) {
        TradeGeneratedEvent ev;
        ev.event_id = "EVT:" + rec.trade_id;
        ev.trade_id = rec.trade_id;
        ev.fill_id = rec.fill_id;
        ev.instrument_id = rec.instrument_id;
        ev.maker_order_id = rec.maker_order_id;
        ev.taker_order_id = rec.taker_order_id;
        ev.execution_price_ticks = rec.execution_price_ticks;
        ev.execution_quantity = rec.execution_quantity;
        ev.simulation_timestamp_ns = rec.simulation_timestamp_ns;
        ev.trade_sequence = rec.trade_sequence;
        ev.matching_sequence = rec.matching_sequence;

        if (!event_sink_->publish(ev)) {
            pub_status = PublicationStatus::Failed;
            failed_events_.push_back(std::move(ev));
        }
    }

    audit_log_.push_back(TradeAuditRecord{
        next_audit_id_++,
        rec.trade_id,
        rec.fill_id,
        true,
        pub_status,
        pub_status == PublicationStatus::Failed ? "Committed trade; event publish failed" : "Committed",
        rec.simulation_timestamp_ns
    });

    res.accepted = true;
    res.trade_id = rec.trade_id;
    res.publication_status = pub_status;
    return res;
}

std::vector<TradeCreationResult> TradeGenerator::generate_trades(
    const std::vector<fill_accounting::FillRecord>& fills) {
    std::vector<TradeCreationResult> results;
    results.reserve(fills.size());
    for (const auto& f : fills) {
        results.push_back(generate_trade(f));
    }
    return results;
}

std::size_t TradeGenerator::retry_failed_publications() {
    if (event_sink_ == nullptr || failed_events_.empty()) {
        return 0;
    }
    std::size_t retried = 0;
    std::vector<TradeGeneratedEvent> still_failed;
    for (const auto& ev : failed_events_) {
        if (event_sink_->publish(ev)) {
            ++retried;
            audit_log_.push_back(TradeAuditRecord{
                next_audit_id_++, ev.trade_id, ev.fill_id, true,
                PublicationStatus::Published, "Publication retry succeeded",
                ev.simulation_timestamp_ns
            });
        } else {
            still_failed.push_back(ev);
        }
    }
    failed_events_ = std::move(still_failed);
    return retried;
}

std::optional<TradeRecord> TradeGenerator::find_by_trade_id(const std::string& trade_id) const {
    auto it = by_trade_id_.find(trade_id);
    return it == by_trade_id_.end() ? std::nullopt : std::optional<TradeRecord>{trades_[it->second]};
}

std::optional<TradeRecord> TradeGenerator::find_by_fill_id(std::uint64_t fill_id) const {
    auto it = by_fill_id_.find(fill_id);
    return it == by_fill_id_.end() ? std::nullopt : std::optional<TradeRecord>{trades_[it->second]};
}

std::vector<TradeRecord> TradeGenerator::find_by_maker(order_book::core::OrderId maker_id) const {
    std::vector<TradeRecord> out;
    auto it = by_maker_.find(maker_id);
    if (it != by_maker_.end()) {
        out.reserve(it->second.size());
        for (std::size_t idx : it->second) out.push_back(trades_[idx]);
    }
    return out;
}

std::vector<TradeRecord> TradeGenerator::find_by_taker(order_book::core::OrderId taker_id) const {
    std::vector<TradeRecord> out;
    auto it = by_taker_.find(taker_id);
    if (it != by_taker_.end()) {
        out.reserve(it->second.size());
        for (std::size_t idx : it->second) out.push_back(trades_[idx]);
    }
    return out;
}

std::vector<TradeRecord> TradeGenerator::find_by_instrument(const std::string& instrument_id) const {
    std::vector<TradeRecord> out;
    auto it = by_instrument_.find(instrument_id);
    if (it != by_instrument_.end()) {
        out.reserve(it->second.size());
        for (std::size_t idx : it->second) out.push_back(trades_[idx]);
    }
    return out;
}

} // namespace lob::matching_engine::trade_generation
