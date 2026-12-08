#include <gtest/gtest.h>

#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "ingestion/event_normalization/normalized_event.hpp"
#include "replay/dispatch/back_pressure_controller.hpp"
#include "replay/dispatch/error_policy_manager.hpp"
#include "replay/dispatch/event_context.hpp"
#include "replay/dispatch/event_dispatch_config.hpp"
#include "replay/dispatch/event_dispatch_interfaces.hpp"
#include "replay/dispatch/event_dispatch_types.hpp"
#include "replay/dispatch/event_execution_engine.hpp"
#include "replay/dispatch/event_processing_metrics.hpp"
#include "replay/dispatch/handler_error_manager.hpp"

namespace lob::replay::dispatch {
namespace {

using lob::ingestion::event_normalization::AddOrderEvent;
using lob::ingestion::event_normalization::CanonicalEventType;
using lob::ingestion::event_normalization::CanonicalSide;
using lob::ingestion::event_normalization::NormalizedMarketEvent;

NormalizedMarketEvent make_sample_event(const std::string& event_id = "evt-1") {
    NormalizedMarketEvent event;
    event.event_id = event_id;
    event.instrument_id = "INST-1";
    event.symbol = "BTC-USD";
    event.event_type = CanonicalEventType::AddOrder;
    AddOrderEvent add;
    add.order_id = "ord-1";
    add.side = CanonicalSide::Buy;
    add.price_ticks = 10000;
    add.quantity_units = 5;
    event.payload = add;
    event.timestamps.exchange_timestamp.epoch_nanoseconds = 1'000'000'000;
    return event;
}

EventContext make_sample_context(std::uint64_t seq = 1) {
    EventContext ctx;
    ctx.replay_sequence = seq;
    ctx.simulation_time_ns = 1'000'000'000;
    ctx.event_time_ns = 1'000'000'000;
    ctx.replay_run_id = "run-1";
    ctx.source_id = "src-1";
    ctx.instrument_id = "INST-1";
    return ctx;
}

class RecordingHandler final : public IEventHandler {
public:
    RecordingHandler(std::string id,
                     std::vector<std::string>* log,
                     HandlerResult result = HandlerResult::success(),
                     bool back_pressured = false)
        : id_(std::move(id)),
          log_(log),
          result_(std::move(result)),
          back_pressured_(back_pressured) {}

    std::string handler_id() const override { return id_; }
    std::string handler_name() const override { return id_ + "_name"; }

    HandlerResult handle_event(const NormalizedMarketEvent& /*event*/,
                               const EventContext& /*context*/) override {
        if (log_ != nullptr) {
            log_->push_back(id_);
        }
        return result_;
    }

    bool is_back_pressured() const override { return back_pressured_; }

private:
    std::string id_;
    std::vector<std::string>* log_;
    HandlerResult result_;
    bool back_pressured_{false};
};

class ThrowingStdHandler final : public IEventHandler {
public:
    explicit ThrowingStdHandler(std::string id) : id_(std::move(id)) {}

    std::string handler_id() const override { return id_; }
    std::string handler_name() const override { return id_; }

    HandlerResult handle_event(const NormalizedMarketEvent& /*event*/,
                               const EventContext& /*context*/) override {
        throw std::runtime_error("boom from std::exception");
    }

private:
    std::string id_;
};

class ThrowingUnknownHandler final : public IEventHandler {
public:
    explicit ThrowingUnknownHandler(std::string id) : id_(std::move(id)) {}

    std::string handler_id() const override { return id_; }
    std::string handler_name() const override { return id_; }

    HandlerResult handle_event(const NormalizedMarketEvent& /*event*/,
                               const EventContext& /*context*/) override {
        throw 42;
    }

private:
    std::string id_;
};

HandlerRegistration make_reg(const std::string& id,
                             std::shared_ptr<IEventHandler> handler,
                             bool enabled = true) {
    HandlerRegistration reg;
    reg.handler_id = id;
    reg.handler_name = id;
    reg.subscribed_types = {CanonicalEventType::AddOrder};
    reg.priority = 0;
    reg.enabled = enabled;
    reg.handler = std::move(handler);
    return reg;
}

TEST(EventExecutionEngineTest, ExecutesHandlersInExactDeterministicOrderAndSkipsDisabled) {
    std::vector<std::string> order;
    std::vector<HandlerRegistration> regs{
        make_reg("h1", std::make_shared<RecordingHandler>("h1", &order), true),
        make_reg("h2_disabled", std::make_shared<RecordingHandler>("h2_disabled", &order), false),
        make_reg("h3_null", nullptr, true),
        make_reg("h4", std::make_shared<RecordingHandler>("h4", &order), true),
    };

    EventExecutionEngine engine;
    const auto outcome =
        engine.execute(make_sample_event(), make_sample_context(), regs, ErrorPolicy::FailFast);

    EXPECT_EQ(order, (std::vector<std::string>{"h1", "h4"}));
    EXPECT_EQ(outcome.handlers_invoked, 2u);
    EXPECT_EQ(outcome.handlers_succeeded, 2u);
    EXPECT_EQ(outcome.handlers_failed, 0u);
    EXPECT_FALSE(outcome.halt_requested);
    EXPECT_FALSE(outcome.any_back_pressure_requested);
}

TEST(EventExecutionEngineTest, CatchesStdAndUnknownExceptionsAndStopsOnFailFast) {
    std::vector<std::string> order;
    std::vector<HandlerRegistration> regs{
        make_reg("h_throw", std::make_shared<ThrowingStdHandler>("h_throw")),
        make_reg("h_after", std::make_shared<RecordingHandler>("h_after", &order)),
    };

    EventExecutionEngine engine;
    const auto outcome =
        engine.execute(make_sample_event(), make_sample_context(), regs, ErrorPolicy::FailFast);

    EXPECT_TRUE(order.empty());
    EXPECT_EQ(outcome.handlers_invoked, 1u);
    EXPECT_EQ(outcome.handlers_failed, 1u);
    EXPECT_TRUE(outcome.halt_requested);
    ASSERT_EQ(outcome.handler_records.size(), 1u);
    EXPECT_EQ(outcome.handler_records[0].result.error_code, "HANDLER_EXCEPTION");
    EXPECT_EQ(outcome.handler_records[0].result.error_message, "boom from std::exception");

    std::vector<HandlerRegistration> regs_unknown{
        make_reg("h_unknown", std::make_shared<ThrowingUnknownHandler>("h_unknown")),
    };
    const auto unknown_outcome = engine.execute(
        make_sample_event(), make_sample_context(), regs_unknown, ErrorPolicy::SkipAndLog);
    EXPECT_EQ(unknown_outcome.handlers_failed, 1u);
    EXPECT_FALSE(unknown_outcome.halt_requested);
    ASSERT_EQ(unknown_outcome.handler_records.size(), 1u);
    EXPECT_EQ(unknown_outcome.handler_records[0].result.error_code, "HANDLER_UNKNOWN_EXCEPTION");
}

TEST(EventExecutionEngineTest, DetectsBackPressureFromHandlerAndResult) {
    std::vector<std::string> order;
    std::vector<HandlerRegistration> regs{
        make_reg("h_bp_flag",
                 std::make_shared<RecordingHandler>("h_bp_flag", &order, HandlerResult::success(), true)),
        make_reg("h_bp_result",
                 std::make_shared<RecordingHandler>(
                     "h_bp_result", &order, HandlerResult::success(0, true), false)),
    };

    EventExecutionEngine engine;
    const auto outcome =
        engine.execute(make_sample_event(), make_sample_context(), regs, ErrorPolicy::FailFast);

    EXPECT_TRUE(outcome.any_back_pressure_requested);
    ASSERT_EQ(outcome.handler_records.size(), 2u);
    EXPECT_TRUE(outcome.handler_records[0].result.back_pressure_requested);
    EXPECT_TRUE(outcome.handler_records[1].result.back_pressure_requested);
}

TEST(BackPressureControllerTest, WatermarkTransitionsAndHysteresisRecovery) {
    BackPressureController ctrl(BackPressurePolicy::Block, 10, 4);

    EXPECT_EQ(ctrl.current_state(), BackPressureState::Normal);
    EXPECT_FALSE(ctrl.should_block());

    // Below high watermark remains Normal.
    EXPECT_EQ(ctrl.update_queue_depth(9), BackPressureState::Normal);

    // Reaching high watermark enters HighWatermark, sustained enters Blocked.
    EXPECT_EQ(ctrl.update_queue_depth(10), BackPressureState::HighWatermark);
    EXPECT_FALSE(ctrl.should_block());
    EXPECT_EQ(ctrl.update_queue_depth(11), BackPressureState::Blocked);
    EXPECT_TRUE(ctrl.should_block());

    // Hysteresis band (between low=4 and high=10) remains Blocked.
    EXPECT_EQ(ctrl.update_queue_depth(7), BackPressureState::Blocked);
    EXPECT_TRUE(ctrl.should_block());

    // Dropping to <= low watermark transitions to Recovered, then Normal.
    EXPECT_EQ(ctrl.update_queue_depth(4), BackPressureState::Recovered);
    EXPECT_FALSE(ctrl.should_block());
    EXPECT_EQ(ctrl.update_queue_depth(2), BackPressureState::Normal);
    EXPECT_GE(ctrl.transition_count(), 4u);

    // Handler back-pressure signal blocks immediately under Block policy.
    ctrl.signal_handler_back_pressure("h1", true);
    EXPECT_EQ(ctrl.current_state(), BackPressureState::Blocked);
    EXPECT_TRUE(ctrl.should_block());

    ctrl.signal_handler_back_pressure("h1", false);
    EXPECT_EQ(ctrl.current_state(), BackPressureState::Recovered);

    ctrl.reset();
    EXPECT_EQ(ctrl.current_state(), BackPressureState::Normal);
    EXPECT_EQ(ctrl.transition_count(), 0u);
}

TEST(BackPressureControllerTest, SlowDownPolicyNeverBlocks) {
    BackPressureController ctrl(BackPressurePolicy::SlowDown, 5, 2);
    EXPECT_EQ(ctrl.update_queue_depth(10), BackPressureState::HighWatermark);
    EXPECT_FALSE(ctrl.should_block());
    ctrl.signal_handler_back_pressure("h1", true);
    EXPECT_EQ(ctrl.current_state(), BackPressureState::HighWatermark);
    EXPECT_FALSE(ctrl.should_block());
}

TEST(EventProcessingMetricsTest, RecordsDeterministicCountersAndDurations) {
    EventProcessingMetrics metrics;
    metrics.record_received();
    metrics.record_received();
    metrics.record_dispatched();
    metrics.record_succeeded();
    metrics.record_failed();
    metrics.record_quarantined();
    metrics.record_unhandled();
    metrics.record_back_pressure();
    metrics.record_event_type(CanonicalEventType::AddOrder);
    metrics.record_event_type(CanonicalEventType::AddOrder);
    metrics.record_event_type(CanonicalEventType::Trade);
    metrics.record_handler_invocation("h1", true, 100);
    metrics.record_handler_invocation("h1", false, 200);
    metrics.record_dispatch_duration_ns(100);
    metrics.record_dispatch_duration_ns(300);

    const auto snap = metrics.snapshot();
    EXPECT_EQ(snap.total_received, 2u);
    EXPECT_EQ(snap.total_dispatched, 1u);
    EXPECT_EQ(snap.total_succeeded, 1u);
    EXPECT_EQ(snap.total_failed, 1u);
    EXPECT_EQ(snap.total_quarantined, 1u);
    EXPECT_EQ(snap.total_unhandled, 1u);
    EXPECT_EQ(snap.back_pressure_events, 1u);
    EXPECT_EQ(snap.counts_by_event_type.at("AddOrder"), 2u);
    EXPECT_EQ(snap.counts_by_event_type.at("Trade"), 1u);
    EXPECT_EQ(snap.counts_by_handler.at("h1"), 2u);
    EXPECT_EQ(snap.total_dispatch_time_ns, 400u);
    EXPECT_DOUBLE_EQ(snap.avg_dispatch_time_ns, 200.0);
    EXPECT_EQ(snap.max_dispatch_time_ns, 300u);

    metrics.reset();
    const auto empty = metrics.snapshot();
    EXPECT_EQ(empty.total_received, 0u);
    EXPECT_TRUE(empty.counts_by_event_type.empty());
    EXPECT_DOUBLE_EQ(empty.avg_dispatch_time_ns, 0.0);
}

TEST(HandlerErrorManagerAndPolicyTest, TracksErrorsAndEvaluatesPolicies) {
    HandlerErrorManager manager;
    EXPECT_EQ(manager.error_count(), 0u);
    EXPECT_FALSE(manager.has_fatal_error());

    const auto recoverable = HandlerResult::failure("E_REC", "recoverable", HandlerErrorSeverity::Recoverable);
    const auto fatal = HandlerResult::failure("E_FAT", "fatal", HandlerErrorSeverity::Fatal);

    EXPECT_EQ(ErrorPolicyManager::evaluate(ErrorPolicy::FailFast, HandlerResult::success()),
              ErrorAction::Continue);
    EXPECT_EQ(ErrorPolicyManager::evaluate(ErrorPolicy::FailFast, recoverable),
              ErrorAction::HaltReplay);
    EXPECT_EQ(ErrorPolicyManager::evaluate(ErrorPolicy::QuarantineAndContinue, recoverable),
              ErrorAction::QuarantineEvent);
    EXPECT_EQ(ErrorPolicyManager::evaluate(ErrorPolicy::SkipAndLog, recoverable),
              ErrorAction::SkipEvent);
    EXPECT_EQ(ErrorPolicyManager::evaluate(ErrorPolicy::SkipAndLog, fatal),
              ErrorAction::HaltReplay);

    manager.record_error("evt-1", 1, "h1", recoverable, 1000);
    EXPECT_EQ(manager.error_count(), 1u);
    EXPECT_FALSE(manager.has_fatal_error());

    manager.record_error("evt-2", 2, "h2", fatal, 2000);
    EXPECT_EQ(manager.error_count(), 2u);
    EXPECT_TRUE(manager.has_fatal_error());
    EXPECT_EQ(manager.errors()[1].error_code, "E_FAT");

    manager.clear();
    EXPECT_EQ(manager.error_count(), 0u);
    EXPECT_FALSE(manager.has_fatal_error());
}

} // namespace
} // namespace lob::replay::dispatch
