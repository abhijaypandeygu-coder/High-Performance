#include "replay/dispatch/event_dispatcher.hpp"

#include "ingestion/event_normalization/normalized_event.hpp"
#include "replay/checkpointing/checkpoint_interfaces.hpp"
#include "replay/checkpointing/checkpoint_manager.hpp"
#include "replay/checkpointing/checkpoint_state.hpp"
#include "replay/clock/fake_wall_clock_provider.hpp"
#include "replay/clock/replay_clock.hpp"
#include "replay/ordering/ordering_engine.hpp"
#include "replay/window/replay_window_controller.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>
#include <variant>
#include <vector>

namespace {

using namespace lob::replay::dispatch;
using lob::ingestion::event_normalization::AddOrderEvent;
using lob::ingestion::event_normalization::CancelOrderEvent;
using lob::ingestion::event_normalization::CanonicalEventType;
using lob::ingestion::event_normalization::CanonicalSide;
using lob::ingestion::event_normalization::ModifyOrderEvent;
using lob::ingestion::event_normalization::NormalizedMarketEvent;
using lob::ingestion::event_normalization::TradeEvent;
using lob::ingestion::sources::Result;
using namespace lob::replay::ordering;
using namespace lob::replay::window;
using namespace lob::replay::clock;
using namespace lob::replay::checkpointing;

NormalizedMarketEvent make_event(std::uint64_t id_num,
                                 CanonicalEventType type,
                                 std::int64_t ts_ns,
                                 std::string instrument,
                                 CanonicalSide side,
                                 std::int64_t price_ticks,
                                 std::int64_t qty,
                                 std::uint64_t order_id) {
    NormalizedMarketEvent ev;
    ev.event_id = "ev_" + std::to_string(id_num);
    ev.event_type = type;
    ev.primary_event_time_ns = ts_ns;
    ev.timestamps.exchange_timestamp.epoch_nanoseconds = ts_ns;
    ev.timestamps.exchange_timestamp.valid = true;
    ev.timestamps.receive_timestamp.epoch_nanoseconds = ts_ns + 50;
    ev.timestamps.receive_timestamp.valid = true;
    ev.timestamps.ingestion_timestamp.epoch_nanoseconds = ts_ns + 100;
    ev.timestamps.ingestion_timestamp.valid = true;
    ev.source.source_id = "sim_feed";
    ev.instrument_id = std::move(instrument);
    ev.symbol = ev.instrument_id;
    ev.sequence.sequence_number = id_num;

    if (type == CanonicalEventType::AddOrder) {
        AddOrderEvent p;
        p.order_id = std::to_string(order_id);
        p.side = side;
        p.price_ticks = price_ticks;
        p.quantity_units = qty;
        ev.payload = std::move(p);
    } else if (type == CanonicalEventType::ModifyOrder) {
        ModifyOrderEvent p;
        p.order_id = std::to_string(order_id);
        p.side = side;
        p.new_price_ticks = price_ticks;
        p.new_quantity_units = qty;
        ev.payload = std::move(p);
    } else if (type == CanonicalEventType::CancelOrder) {
        CancelOrderEvent p;
        p.order_id = std::to_string(order_id);
        p.side = side;
        p.price_ticks = price_ticks;
        p.canceled_quantity_units = qty;
        ev.payload = std::move(p);
    } else if (type == CanonicalEventType::Trade) {
        TradeEvent p;
        p.trade_id = "tr_" + std::to_string(id_num);
        p.price_ticks = price_ticks;
        p.quantity_units = qty;
        ev.payload = std::move(p);
    }
    return ev;
}

std::vector<NormalizedMarketEvent> make_pipeline_events() {
    std::vector<NormalizedMarketEvent> events;
    events.reserve(40);
    for (std::uint64_t i = 0; i < 40; ++i) {
        const auto ts = 1'000'000'000LL + static_cast<std::int64_t>((i / 2) * 10'000 + (i % 2) * 5'000);
        const std::string inst = (i % 3 == 0) ? "MSFT" : "AAPL";
        const auto side = (i % 2 == 0) ? CanonicalSide::Buy : CanonicalSide::Sell;
        const auto price = (side == CanonicalSide::Buy)
            ? (10000 - static_cast<std::int64_t>(i % 4) * 5)
            : (10005 + static_cast<std::int64_t>(i % 4) * 5);

        CanonicalEventType type = CanonicalEventType::AddOrder;
        if (i > 10 && i % 7 == 0) {
            type = CanonicalEventType::Trade;
        } else if (i > 8 && i % 5 == 0) {
            type = CanonicalEventType::ModifyOrder;
        } else if (i > 12 && i % 9 == 0) {
            type = CanonicalEventType::CancelOrder;
        }
        events.push_back(make_event(i + 1, type, ts, inst, side, price, 100 + static_cast<std::int64_t>(i), 5000 + i));
    }
    std::swap(events[2], events[3]);
    std::swap(events[10], events[11]);
    return events;
}

class OrderBookMockHandler final : public IEventHandler {
public:
    explicit OrderBookMockHandler(std::vector<std::string>& trace) : trace_(trace) {}

    std::string handler_id() const override { return "order_book_mock"; }
    std::string handler_name() const override { return "OrderBookMockHandler"; }

    HandlerResult handle_event(const NormalizedMarketEvent& event, const EventContext& ctx) override {
        trace_.push_back("OB:" + event.event_id + ":" + std::to_string(ctx.replay_sequence));
        ++handled_count;
        return HandlerResult::success(100);
    }

    void reset() override { handled_count = 0; }

    std::uint64_t handled_count{0};

private:
    std::vector<std::string>& trace_;
};

class TradeAuditHandler final : public IEventHandler {
public:
    explicit TradeAuditHandler(std::vector<std::string>& trace) : trace_(trace) {}

    std::string handler_id() const override { return "trade_audit"; }
    std::string handler_name() const override { return "TradeAuditHandler"; }

    HandlerResult handle_event(const NormalizedMarketEvent& event, const EventContext& ctx) override {
        trace_.push_back("TA:" + event.event_id + ":" + std::to_string(ctx.replay_sequence));
        ++trade_count;
        return HandlerResult::success(50);
    }

    void reset() override { trade_count = 0; }

    std::uint64_t trade_count{0};

private:
    std::vector<std::string>& trace_;
};

class MetricsCollectorHandler final : public IEventHandler {
public:
    explicit MetricsCollectorHandler(std::vector<std::string>& trace) : trace_(trace) {}

    std::string handler_id() const override { return "metrics_collector"; }
    std::string handler_name() const override { return "MetricsCollectorHandler"; }

    HandlerResult handle_event(const NormalizedMarketEvent& event, const EventContext& ctx) override {
        trace_.push_back("MC:" + event.event_id + ":" + std::to_string(ctx.replay_sequence));
        ++total_events;
        return HandlerResult::success(25);
    }

    void reset() override { total_events = 0; }

    std::uint64_t total_events{0};

private:
    std::vector<std::string>& trace_;
};

class BookAdapterHandler final : public IEventHandler {
public:
    explicit BookAdapterHandler(InMemoryBookAdapter& book) : book_(book) {}

    std::string handler_id() const override { return "book_adapter_handler"; }
    std::string handler_name() const override { return "BookAdapterHandler"; }

    HandlerResult handle_event(const NormalizedMarketEvent& event, const EventContext& ctx) override {
        BookSnapshot snap = book_.current_snapshot();
        InstrumentBookSnapshot* inst = nullptr;
        for (auto& existing : snap.instruments) {
            if (existing.instrument_id == event.instrument_id) {
                inst = &existing;
                break;
            }
        }
        if (inst == nullptr) {
            InstrumentBookSnapshot created;
            created.instrument_id = event.instrument_id;
            snap.instruments.push_back(std::move(created));
            inst = &snap.instruments.back();
        }

        if (event.event_type == CanonicalEventType::AddOrder &&
            std::holds_alternative<AddOrderEvent>(event.payload)) {
            const auto& add = std::get<AddOrderEvent>(event.payload);
            const bool is_bid = (add.side == CanonicalSide::Buy);
            auto& levels = is_bid ? inst->bids : inst->asks;
            PriceLevelSnapshot* lvl = nullptr;
            for (auto& l : levels) {
                if (l.price_ticks == add.price_ticks) {
                    lvl = &l;
                    break;
                }
            }
            if (lvl == nullptr) {
                PriceLevelSnapshot created;
                created.price_ticks = add.price_ticks;
                levels.push_back(std::move(created));
                std::sort(levels.begin(), levels.end(), [is_bid](const PriceLevelSnapshot& a, const PriceLevelSnapshot& b) {
                    return is_bid ? (a.price_ticks > b.price_ticks) : (a.price_ticks < b.price_ticks);
                });
                for (auto& l : levels) {
                    if (l.price_ticks == add.price_ticks) {
                        lvl = &l;
                        break;
                    }
                }
            }
            BookOrderSnapshot order;
            order.order_id = add.order_id.empty() ? 0 : std::stoull(add.order_id);
            order.side = is_bid ? 0 : 1;
            order.price_ticks = add.price_ticks;
            order.remaining_qty = add.quantity_units;
            order.queue_seq = ctx.replay_sequence;
            lvl->orders.push_back(order);
        } else if (event.event_type == CanonicalEventType::ModifyOrder &&
                   std::holds_alternative<ModifyOrderEvent>(event.payload)) {
            const auto& mod = std::get<ModifyOrderEvent>(event.payload);
            const std::uint64_t oid = mod.order_id.empty() ? 0 : std::stoull(mod.order_id);
            auto& levels = (mod.side == CanonicalSide::Buy) ? inst->bids : inst->asks;
            for (auto& l : levels) {
                for (auto& o : l.orders) {
                    if (o.order_id == oid && mod.new_quantity_units.has_value()) {
                        o.remaining_qty = *mod.new_quantity_units;
                    }
                }
            }
        } else if (event.event_type == CanonicalEventType::CancelOrder &&
                   std::holds_alternative<CancelOrderEvent>(event.payload)) {
            const auto& can = std::get<CancelOrderEvent>(event.payload);
            const std::uint64_t oid = (can.order_id.has_value() && !can.order_id->empty()) ? std::stoull(*can.order_id) : 0;
            auto& levels = (can.side == CanonicalSide::Buy) ? inst->bids : inst->asks;
            for (auto it = levels.begin(); it != levels.end();) {
                auto& orders = it->orders;
                orders.erase(std::remove_if(orders.begin(), orders.end(), [oid](const BookOrderSnapshot& o) {
                                 return o.order_id == oid;
                             }),
                             orders.end());
                if (orders.empty()) {
                    it = levels.erase(it);
                } else {
                    ++it;
                }
            }
        }
        ++inst->book_version;
        book_.set_snapshot(std::move(snap));
        return HandlerResult::success(100);
    }

private:
    InMemoryBookAdapter& book_;
    std::uint64_t next_queue_seq_{0};
};

class SimpleStateProvider final : public IReplayStateProvider, public IReplayPositionProvider {
public:
    SimpleStateProvider(std::string dataset_id, std::string window_fp) {
        clock_.simulation_timestamp_ns = 0;
        clock_.state = ReplayClockState::Ready;
        position_.dataset_id = std::move(dataset_id);
        position_.window_fingerprint = std::move(window_fp);
    }

    ReplayClockSnapshot& clock() { return clock_; }
    ReplayPositionSnapshot& position() { return position_; }

    Result<ReplayClockSnapshot> capture_clock_snapshot() const override {
        return Result<ReplayClockSnapshot>::success(clock_);
    }
    Result<bool> restore_clock_snapshot(const ReplayClockSnapshot& s) override {
        clock_ = s;
        return Result<bool>::success(true);
    }
    Result<ReplayPositionSnapshot> capture_position_snapshot() const override {
        return Result<ReplayPositionSnapshot>::success(position_);
    }
    Result<bool> restore_position_snapshot(const ReplayPositionSnapshot& s) override {
        position_ = s;
        return Result<bool>::success(true);
    }

private:
    ReplayClockSnapshot clock_;
    ReplayPositionSnapshot position_;
};

class FailingHandler final : public IEventHandler {
public:
    explicit FailingHandler(std::uint64_t fail_on_seq) : fail_on_seq_(fail_on_seq) {}

    std::string handler_id() const override { return "failing_handler"; }
    std::string handler_name() const override { return "FailingHandler"; }

    HandlerResult handle_event(const NormalizedMarketEvent&, const EventContext& ctx) override {
        if (ctx.replay_sequence == fail_on_seq_) {
            return HandlerResult::failure("ERR_BOOK_CORRUPT", "Simulated handler failure", HandlerErrorSeverity::Fatal);
        }
        return HandlerResult::success(10);
    }

private:
    std::uint64_t fail_on_seq_{0};
};

struct PipelineRunResult {
    std::vector<std::string> trace;
    DispatchMetricsSnapshot metrics;
    std::uint64_t ob_count{0};
    std::uint64_t trade_count{0};
    std::uint64_t metrics_count{0};
};

PipelineRunResult execute_full_pipeline(const std::vector<NormalizedMarketEvent>& raw_events) {
    // 1. M02.01 OrderingEngine
    OrderingConfiguration ord_cfg;
    ord_cfg.mode = OrderingMode::TimestampFirst;
    ord_cfg.source_priorities["sim_feed"] = 1;
    OrderingEngine ordering_engine(ord_cfg);
    auto ordered_res = ordering_engine.order(raw_events);
    EXPECT_TRUE(ordered_res.ok);

    // 2. M02.03 ReplayWindowController (select AAPL + MSFT)
    ReplayWindowConfiguration win_cfg;
    win_cfg.timestamp_field = lob::replay::window::TimestampField::Exchange;
    win_cfg.instrument_filter_mode = FilterMode::Include;
    win_cfg.instrument_ids = {"AAPL", "MSFT"};
    ReplayWindowController window_ctrl;
    auto win_res = window_ctrl.apply(ordered_res, win_cfg);
    EXPECT_TRUE(win_res.ok);

    // 3. M02.02 ReplayClock (MaxThroughput mode)
    ReplayClockConfiguration clk_cfg;
    clk_cfg.mode = ReplayMode::MaxThroughput;
    ReplayClock replay_clock(win_res.filtered_ordering_result, clk_cfg);
    EXPECT_TRUE(replay_clock.start().ok());

    // 4. M02.05 EventDispatcher
    EventDispatchConfig disp_cfg;
    disp_cfg.error_policy = ErrorPolicy::FailFast;
    disp_cfg.run_id = "pipeline_determinism_test";
    EventDispatcher dispatcher(disp_cfg);

    PipelineRunResult result;
    auto ob = std::make_shared<OrderBookMockHandler>(result.trace);
    auto ta = std::make_shared<TradeAuditHandler>(result.trace);
    auto mc = std::make_shared<MetricsCollectorHandler>(result.trace);

    EXPECT_TRUE(dispatcher.registry().register_handler(HandlerRegistration{
        ob->handler_id(), ob->handler_name(),
        {CanonicalEventType::AddOrder, CanonicalEventType::ModifyOrder, CanonicalEventType::CancelOrder},
        10, true, ob}).ok());

    EXPECT_TRUE(dispatcher.registry().register_handler(HandlerRegistration{
        ta->handler_id(), ta->handler_name(),
        {CanonicalEventType::Trade},
        20, true, ta}).ok());

    EXPECT_TRUE(dispatcher.registry().register_handler(HandlerRegistration{
        mc->handler_id(), mc->handler_name(),
        {CanonicalEventType::AddOrder, CanonicalEventType::ModifyOrder,
         CanonicalEventType::CancelOrder, CanonicalEventType::Trade,
         CanonicalEventType::DepthSnapshot},
        30, true, mc}).ok());

    while (replay_clock.next_ordinal() < replay_clock.total_events()) {
        const auto cur_ord = replay_clock.next_ordinal();
        auto adv = replay_clock.advance_if_eligible();
        EXPECT_TRUE(adv.ok());
        if (!adv.value().eligible) {
            break;
        }
        const auto& ev = win_res.filtered_ordering_result.ordered_events[cur_ord];
        const std::int64_t ts = ev.primary_event_time_ns.value_or(0);

        EventContext ctx;
        ctx.replay_sequence = cur_ord + 1;
        ctx.simulation_time_ns = replay_clock.current_simulation_time();
        ctx.event_time_ns = ts;
        ctx.replay_run_id = disp_cfg.run_id;
        ctx.source_id = ev.source.source_id;
        ctx.instrument_id = ev.instrument_id;

        auto dr = dispatcher.dispatch(ev, ctx);
        EXPECT_EQ(dr.status, DispatchStatus::Success);
    }

    result.metrics = dispatcher.metrics();
    result.ob_count = ob->handled_count;
    result.trade_count = ta->trade_count;
    result.metrics_count = mc->total_events;
    return result;
}

} // namespace

TEST(DispatchIntegrationTest, FullReplayPipelineAndDeterminism) {
    const auto raw_events = make_pipeline_events();

    const auto run1 = execute_full_pipeline(raw_events);
    const auto run2 = execute_full_pipeline(raw_events);

    EXPECT_EQ(run1.trace.size(), run2.trace.size());
    EXPECT_EQ(run1.trace, run2.trace);

    EXPECT_EQ(run1.ob_count, run2.ob_count);
    EXPECT_EQ(run1.trade_count, run2.trade_count);
    EXPECT_EQ(run1.metrics_count, run2.metrics_count);
    EXPECT_EQ(run1.metrics_count, raw_events.size());

    EXPECT_EQ(run1.metrics.total_received, run2.metrics.total_received);
    EXPECT_EQ(run1.metrics.total_dispatched, run2.metrics.total_dispatched);
    EXPECT_EQ(run1.metrics.total_succeeded, run2.metrics.total_succeeded);
    EXPECT_EQ(run1.metrics.total_failed, 0U);
    EXPECT_EQ(run1.metrics.total_quarantined, 0U);
    EXPECT_EQ(run1.metrics.counts_by_event_type, run2.metrics.counts_by_event_type);
    EXPECT_EQ(run1.metrics.counts_by_handler, run2.metrics.counts_by_handler);
}

TEST(DispatchIntegrationTest, CheckpointResumeMatchesUninterruptedReplayBitForBit) {
    const auto raw_events = make_pipeline_events();
    OrderingConfiguration ord_cfg;
    ord_cfg.mode = OrderingMode::TimestampFirst;
    ord_cfg.source_priorities["sim_feed"] = 1;
    OrderingEngine ordering_engine(ord_cfg);
    const auto ordered_res = ordering_engine.order(raw_events);
    ASSERT_TRUE(ordered_res.ok);
    const auto& ordered = ordered_res.ordered_events;

    const auto temp_dir = std::filesystem::temp_directory_path() / "lob_disp_ckpt_integration";
    std::filesystem::remove_all(temp_dir);
    std::filesystem::create_directories(temp_dir);

    // 1. Uninterrupted full replay
    InMemoryBookAdapter full_book;
    EventDispatcher full_dispatcher;
    auto full_handler = std::make_shared<BookAdapterHandler>(full_book);
    ASSERT_TRUE(full_dispatcher.registry().register_handler(HandlerRegistration{
        full_handler->handler_id(), full_handler->handler_name(),
        {CanonicalEventType::AddOrder, CanonicalEventType::ModifyOrder,
         CanonicalEventType::CancelOrder, CanonicalEventType::Trade},
        1, true, full_handler}).ok());

    for (std::size_t i = 0; i < ordered.size(); ++i) {
        const auto& ev = ordered[i];
        const std::int64_t ts = ev.primary_event_time_ns.value_or(0);
        EventContext ctx;
        ctx.replay_sequence = i + 1;
        ctx.simulation_time_ns = ts;
        ctx.event_time_ns = ts;
        ctx.instrument_id = ev.instrument_id;
        auto dr = full_dispatcher.dispatch(ev, ctx);
        ASSERT_EQ(dr.status, DispatchStatus::Success);
    }

    // 2. Partial replay up to N, take checkpoint via CheckpointManager
    const std::size_t split_index = 20;
    InMemoryBookAdapter partial_book;
    SimpleStateProvider partial_state("ds_disp_ckpt", "fp_disp_ckpt");
    EventDispatcher partial_dispatcher;
    auto partial_handler = std::make_shared<BookAdapterHandler>(partial_book);
    ASSERT_TRUE(partial_dispatcher.registry().register_handler(HandlerRegistration{
        partial_handler->handler_id(), partial_handler->handler_name(),
        {CanonicalEventType::AddOrder, CanonicalEventType::ModifyOrder,
         CanonicalEventType::CancelOrder, CanonicalEventType::Trade},
        1, true, partial_handler}).ok());

    for (std::size_t i = 0; i < split_index; ++i) {
        const auto& ev = ordered[i];
        const std::int64_t ts = ev.primary_event_time_ns.value_or(0);
        EventContext ctx;
        ctx.replay_sequence = i + 1;
        ctx.simulation_time_ns = ts;
        ctx.event_time_ns = ts;
        ctx.instrument_id = ev.instrument_id;
        ASSERT_EQ(partial_dispatcher.dispatch(ev, ctx).status, DispatchStatus::Success);
        partial_state.clock().simulation_timestamp_ns = ts;
        partial_state.position().last_processed_ordinal = i + 1;
        partial_state.position().processed_event_count = i + 1;
        partial_state.position().next_selected_cursor = i + 1;
    }

    CheckpointConfig ckpt_cfg;
    ckpt_cfg.enabled = true;
    ckpt_cfg.checkpoint_dir = temp_dir.string();
    ckpt_cfg.interval_mode = CheckpointIntervalMode::EventCount;
    ckpt_cfg.event_interval = 20;
    ckpt_cfg.max_retained_checkpoints = 4;
    ckpt_cfg.strict_compatibility = true;

    ReplayCompatibilityContext compat;
    compat.dataset_id = "ds_disp_ckpt";
    compat.dataset_fingerprint = "fp_ds";
    compat.replay_config_fingerprint = "fp_replay";
    compat.ordering_policy_id = "composite";
    compat.ordering_config_fingerprint = "fp_order";
    compat.window_config_fingerprint = "fp_disp_ckpt";
    compat.book_schema_version = 1;

    CheckpointManager primary_mgr(
        ckpt_cfg, "disp_ckpt_run", compat,
        &partial_book, &partial_state, &partial_state);
    CheckpointRequest req;
    req.reason = "split_at_20";
    auto ckpt_res = primary_mgr.create_checkpoint(req);
    ASSERT_TRUE(ckpt_res.ok());
    const std::string ckpt_id = ckpt_res.value().info.checkpoint_id;

    // 3. Restore into fresh InMemoryBookAdapter + fresh EventDispatcher and replay N..end
    InMemoryBookAdapter resumed_book;
    SimpleStateProvider resumed_state("ds_disp_ckpt", "fp_disp_ckpt");
    CheckpointManager restore_mgr(
        ckpt_cfg, "disp_ckpt_run", compat,
        &resumed_book, &resumed_state, &resumed_state);
    auto restore_res = restore_mgr.restore_checkpoint(ckpt_id, compat);
    ASSERT_TRUE(restore_res.ok());
    EXPECT_EQ(resumed_state.position().next_selected_cursor, split_index);

    EventDispatcher resumed_dispatcher;
    auto resumed_handler = std::make_shared<BookAdapterHandler>(resumed_book);
    ASSERT_TRUE(resumed_dispatcher.registry().register_handler(HandlerRegistration{
        resumed_handler->handler_id(), resumed_handler->handler_name(),
        {CanonicalEventType::AddOrder, CanonicalEventType::ModifyOrder,
         CanonicalEventType::CancelOrder, CanonicalEventType::Trade},
        1, true, resumed_handler}).ok());

    for (std::size_t i = resumed_state.position().next_selected_cursor; i < ordered.size(); ++i) {
        const auto& ev = ordered[i];
        const std::int64_t ts = ev.primary_event_time_ns.value_or(0);
        EventContext ctx;
        ctx.replay_sequence = i + 1;
        ctx.simulation_time_ns = ts;
        ctx.event_time_ns = ts;
        ctx.instrument_id = ev.instrument_id;
        ASSERT_EQ(resumed_dispatcher.dispatch(ev, ctx).status, DispatchStatus::Success);
    }

    // 4. Verify bit-for-bit identical BookSnapshot
    EXPECT_EQ(full_book.current_snapshot(), resumed_book.current_snapshot());

    std::filesystem::remove_all(temp_dir);
}

TEST(DispatchIntegrationTest, FailFastHaltsAndQuarantinesInvalidEventsToDisk) {
    const auto temp_dir = std::filesystem::temp_directory_path() / "lob_disp_quarantine_integration";
    std::filesystem::remove_all(temp_dir);

    EventDispatchConfig cfg;
    cfg.error_policy = ErrorPolicy::FailFast;
    cfg.enable_validation = true;
    cfg.quarantine_directory = temp_dir.string();
    cfg.run_id = "failfast_quarantine_run";

    EventDispatcher dispatcher(cfg);
    auto failing = std::make_shared<FailingHandler>(3);
    ASSERT_TRUE(dispatcher.registry().register_handler(HandlerRegistration{
        failing->handler_id(), failing->handler_name(),
        {CanonicalEventType::AddOrder}, 1, true, failing}).ok());

    // Event 1: Valid -> Success
    auto ev1 = make_event(1, CanonicalEventType::AddOrder, 1000, "AAPL", CanonicalSide::Buy, 10000, 100, 101);
    EventContext ctx1{1, 1000, 1000, cfg.run_id, "sim_feed", "AAPL", BackPressureState::Normal};
    EXPECT_EQ(dispatcher.dispatch(ev1, ctx1).status, DispatchStatus::Success);

    // Event 2: Invalid (empty instrument_id) -> Quarantined to disk
    auto ev2 = make_event(2, CanonicalEventType::AddOrder, 2000, "", CanonicalSide::Buy, 10000, 100, 102);
    EventContext ctx2{2, 2000, 2000, cfg.run_id, "sim_feed", "", BackPressureState::Normal};
    auto r2 = dispatcher.dispatch(ev2, ctx2);
    EXPECT_EQ(r2.status, DispatchStatus::InvalidEventQuarantined);
    EXPECT_TRUE(r2.quarantined);
    EXPECT_FALSE(dispatcher.is_halted());

    // Event 3: Valid event, but FailingHandler fails on seq 3 -> FailFast halts dispatcher
    auto ev3 = make_event(3, CanonicalEventType::AddOrder, 3000, "AAPL", CanonicalSide::Buy, 10000, 100, 103);
    EventContext ctx3{3, 3000, 3000, cfg.run_id, "sim_feed", "AAPL", BackPressureState::Normal};
    auto r3 = dispatcher.dispatch(ev3, ctx3);
    EXPECT_EQ(r3.status, DispatchStatus::HandlerFailed);
    EXPECT_TRUE(dispatcher.is_halted());

    // Event 4: Subsequent event returns Halted
    auto ev4 = make_event(4, CanonicalEventType::AddOrder, 4000, "AAPL", CanonicalSide::Buy, 10000, 100, 104);
    EventContext ctx4{4, 4000, 4000, cfg.run_id, "sim_feed", "AAPL", BackPressureState::Normal};
    EXPECT_EQ(dispatcher.dispatch(ev4, ctx4).status, DispatchStatus::Halted);

    // Flush quarantine and verify files on disk
    ASSERT_TRUE(dispatcher.quarantine().flush().ok());
    const auto summary = dispatcher.quarantine().summary();
    EXPECT_EQ(summary.total_quarantined, 1U);
    EXPECT_TRUE(std::filesystem::exists(summary.manifest_path));

    std::filesystem::remove_all(temp_dir);
}
