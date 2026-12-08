#pragma once

#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "matching_engine/fill_accounting/fill_accounting_types.hpp"
#include "matching_engine/trade_generation/trade_id_allocator.hpp"
#include "matching_engine/trade_generation/trade_types.hpp"

namespace lob::matching_engine::trade_generation {

class ITradeEventSink {
public:
    virtual ~ITradeEventSink() = default;
    virtual bool publish(const TradeGeneratedEvent& event) = 0;
};

class InMemoryTradeEventSink final : public ITradeEventSink {
public:
    bool publish(const TradeGeneratedEvent& event) override {
        if (fail_next_publish_) {
            fail_next_publish_ = false;
            return false;
        }
        events_.push_back(event);
        return true;
    }

    void set_fail_next_publish(bool fail) noexcept { fail_next_publish_ = fail; }
    const std::vector<TradeGeneratedEvent>& events() const noexcept { return events_; }

private:
    bool fail_next_publish_{false};
    std::vector<TradeGeneratedEvent> events_;
};

/// Authoritative trade generator, immutable trade repository, audit logger,
/// and idempotent event publisher.
class TradeGenerator {
public:
    explicit TradeGenerator(
        std::string replay_run_id = "RUN_001",
        ITradeEventSink* event_sink = nullptr,
        bool allow_zero_timestamp = true);

    TradeCreationResult generate_trade(const fill_accounting::FillRecord& fill);

    std::vector<TradeCreationResult> generate_trades(
        const std::vector<fill_accounting::FillRecord>& fills);

    /// Idempotently retries any committed trades whose event publication failed.
    std::size_t retry_failed_publications();

    std::optional<TradeRecord> find_by_trade_id(const std::string& trade_id) const;
    std::optional<TradeRecord> find_by_fill_id(std::uint64_t fill_id) const;
    std::vector<TradeRecord> find_by_maker(order_book::core::OrderId maker_id) const;
    std::vector<TradeRecord> find_by_taker(order_book::core::OrderId taker_id) const;
    std::vector<TradeRecord> find_by_instrument(const std::string& instrument_id) const;

    std::size_t trade_count() const noexcept { return trades_.size(); }
    const std::vector<TradeRecord>& all_trades() const noexcept { return trades_; }
    const std::vector<TradeAuditRecord>& audit_log() const noexcept { return audit_log_; }
    TradeIdAllocator& allocator() noexcept { return allocator_; }

private:
    std::string replay_run_id_;
    ITradeEventSink* event_sink_{nullptr};
    bool allow_zero_timestamp_{true};
    TradeIdAllocator allocator_;
    std::uint64_t next_audit_id_{1};

    std::vector<TradeRecord> trades_;
    std::vector<TradeAuditRecord> audit_log_;
    std::vector<TradeGeneratedEvent> failed_events_;

    std::unordered_map<std::string, std::size_t> by_trade_id_;
    std::unordered_map<std::uint64_t, std::size_t> by_fill_id_;
    std::unordered_map<order_book::core::OrderId, std::vector<std::size_t>> by_maker_;
    std::unordered_map<order_book::core::OrderId, std::vector<std::size_t>> by_taker_;
    std::unordered_map<std::string, std::vector<std::size_t>> by_instrument_;
};

} // namespace lob::matching_engine::trade_generation
