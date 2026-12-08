#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <vector>

#include "replay/dispatch/event_dispatcher.hpp"
#include "replay/dispatch/invalid_event_quarantine.hpp"
#include "replay/dispatch/invalid_event_validator.hpp"

namespace lob::replay::dispatch {
namespace {

using lob::ingestion::event_normalization::AddOrderEvent;
using lob::ingestion::event_normalization::CancelOrderEvent;
using lob::ingestion::event_normalization::CanonicalEventType;
using lob::ingestion::event_normalization::CanonicalSide;
using lob::ingestion::event_normalization::DepthSnapshotEvent;
using lob::ingestion::event_normalization::ModifyOrderEvent;
using lob::ingestion::event_normalization::NormalizedMarketEvent;
using lob::ingestion::event_normalization::PriceLevel;
using lob::ingestion::event_normalization::TradeEvent;

NormalizedMarketEvent make_valid_add_order(const std::string& id = "evt-1",
                                           std::int64_t price = 10000,
                                           std::int64_t qty = 50,
                                           std::int64_t ts_ns = 1'700'000'000'000'000'000LL) {
    NormalizedMarketEvent evt;
    evt.event_id = id;
    evt.instrument_id = "AAPL.NASDAQ";
    evt.symbol = "AAPL";
    evt.venue_id = "NASDAQ";
    evt.event_type = CanonicalEventType::AddOrder;
    evt.timestamps.exchange_timestamp.epoch_nanoseconds = ts_ns;
    evt.timestamps.exchange_timestamp.valid = true;
    evt.source.source_id = "itch_feed_1";

    AddOrderEvent add;
    add.order_id = "ord-" + id;
    add.side = CanonicalSide::Buy;
    add.price_ticks = price;
    add.quantity_units = qty;
    evt.payload = add;
    return evt;
}

NormalizedMarketEvent make_valid_trade(const std::string& id = "trd-1",
                                       std::int64_t price = 10005,
                                       std::int64_t qty = 10) {
    NormalizedMarketEvent evt;
    evt.event_id = id;
    evt.instrument_id = "AAPL.NASDAQ";
    evt.symbol = "AAPL";
    evt.event_type = CanonicalEventType::Trade;
    evt.timestamps.exchange_timestamp.epoch_nanoseconds = 1'700'000'000'000'000'500LL;
    evt.timestamps.exchange_timestamp.valid = true;

    TradeEvent trd;
    trd.trade_id = id;
    trd.price_ticks = price;
    trd.quantity_units = qty;
    evt.payload = trd;
    return evt;
}

EventContext make_context(std::uint64_t seq = 1, std::int64_t ts_ns = 1'700'000'000'000'000'000LL) {
    EventContext ctx;
    ctx.replay_sequence = seq;
    ctx.simulation_time_ns = ts_ns;
    ctx.event_time_ns = ts_ns;
    ctx.replay_run_id = "test_run";
    ctx.source_id = "itch_feed_1";
    ctx.instrument_id = "AAPL.NASDAQ";
    return ctx;
}

class RecordingHandler : public IEventHandler {
public:
    RecordingHandler(std::string id,
                     std::vector<std::string>* shared_log = nullptr,
                     bool fail = false,
                     HandlerErrorSeverity severity = HandlerErrorSeverity::Recoverable,
                     bool request_bp = false)
        : id_(std::move(id)),
          shared_log_(shared_log),
          fail_(fail),
          severity_(severity),
          request_bp_(request_bp) {}

    [[nodiscard]] std::string handler_id() const override { return id_; }
    [[nodiscard]] std::string handler_name() const override { return "RecordingHandler_" + id_; }

    [[nodiscard]] HandlerResult handle_event(const NormalizedMarketEvent& event,
                                             const EventContext& /*context*/) override {
        ++call_count;
        seen_events.push_back(event.event_id);
        if (shared_log_) {
            shared_log_->push_back(id_ + ":" + event.event_id);
        }
        if (fail_) {
            return HandlerResult::failure("ERR_TEST", "simulated handler failure", severity_, 100, request_bp_);
        }
        return HandlerResult::success(100, request_bp_);
    }

    void reset() override {
        call_count = 0;
        seen_events.clear();
        reset_called = true;
    }

    int call_count{0};
    bool reset_called{false};
    std::vector<std::string> seen_events;

private:
    std::string id_;
    std::vector<std::string>* shared_log_;
    bool fail_;
    HandlerErrorSeverity severity_;
    bool request_bp_;
};

// --- InvalidEventValidator Tests ---

TEST(InvalidEventValidatorTest, ValidEventsPass) {
    InvalidEventValidator validator;

    EXPECT_TRUE(validator.validate(make_valid_add_order()).valid);
    EXPECT_TRUE(validator.validate(make_valid_trade()).valid);

    NormalizedMarketEvent cancel = make_valid_add_order("c-1");
    cancel.event_type = CanonicalEventType::CancelOrder;
    cancel.payload = CancelOrderEvent{};
    EXPECT_TRUE(validator.validate(cancel).valid);

    NormalizedMarketEvent mod = make_valid_add_order("m-1");
    mod.event_type = CanonicalEventType::ModifyOrder;
    mod.payload = ModifyOrderEvent{};
    EXPECT_TRUE(validator.validate(mod).valid);

    NormalizedMarketEvent snap = make_valid_add_order("s-1");
    snap.event_type = CanonicalEventType::DepthSnapshot;
    DepthSnapshotEvent snap_payload;
    snap_payload.bids.push_back(PriceLevel{10000, 20});
    snap_payload.asks.push_back(PriceLevel{10010, 30});
    snap.payload = snap_payload;
    EXPECT_TRUE(validator.validate(snap).valid);
}

TEST(InvalidEventValidatorTest, RejectsMissingEventIdAndInstrument) {
    InvalidEventValidator validator;

    auto no_id = make_valid_add_order("");
    auto res1 = validator.validate(no_id);
    EXPECT_FALSE(res1.valid);
    EXPECT_EQ(res1.error_code, "MISSING_EVENT_ID");

    auto no_inst = make_valid_add_order("evt-2");
    no_inst.instrument_id.clear();
    no_inst.symbol.clear();
    auto res2 = validator.validate(no_inst);
    EXPECT_FALSE(res2.valid);
    EXPECT_EQ(res2.error_code, "MISSING_INSTRUMENT");
}

TEST(InvalidEventValidatorTest, RejectsPayloadMismatchAndInvalidTimestamp) {
    InvalidEventValidator validator;

    auto mismatch = make_valid_add_order("evt-3");
    mismatch.event_type = CanonicalEventType::Trade; // payload is still AddOrderEvent
    auto res1 = validator.validate(mismatch);
    EXPECT_FALSE(res1.valid);
    EXPECT_EQ(res1.error_code, "PAYLOAD_TYPE_MISMATCH");

    auto bad_ts = make_valid_add_order("evt-4", 100, 10, 0);
    auto res2 = validator.validate(bad_ts);
    EXPECT_FALSE(res2.valid);
    EXPECT_EQ(res2.error_code, "INVALID_TIMESTAMP");
}

TEST(InvalidEventValidatorTest, RejectsInvalidQuantityAndPrice) {
    InvalidEventValidator validator;

    auto zero_qty = make_valid_add_order("evt-5", 100, 0);
    auto res1 = validator.validate(zero_qty);
    EXPECT_FALSE(res1.valid);
    EXPECT_EQ(res1.error_code, "INVALID_QUANTITY");

    auto neg_price = make_valid_trade("trd-2", -5, 10);
    auto res2 = validator.validate(neg_price);
    EXPECT_FALSE(res2.valid);
    EXPECT_EQ(res2.error_code, "INVALID_PRICE");
}

// --- InvalidEventQuarantine Tests ---

TEST(InvalidEventQuarantineTest, InMemoryModeStoresAndLoadsRecords) {
    InvalidEventQuarantine q("", "mem_run");
    EXPECT_FALSE(q.is_persistent());

    InvalidEventRecord r1;
    r1.event_id = "bad-1";
    r1.replay_sequence = 7;
    r1.instrument_id = "AAPL.NASDAQ";
    r1.event_type = CanonicalEventType::AddOrder;
    r1.error_code = "INVALID_QUANTITY";
    r1.failure_reason = "quantity <= 0";

    ASSERT_TRUE(q.quarantine(r1).ok());
    ASSERT_TRUE(q.flush().ok());

    const auto sum = q.summary();
    EXPECT_EQ(sum.run_id, "mem_run");
    EXPECT_EQ(sum.total_quarantined, 1u);
    EXPECT_EQ(sum.counts_by_reason.at("INVALID_QUANTITY"), 1u);

    const auto loaded = q.load_quarantined_events();
    ASSERT_TRUE(loaded.ok());
    ASSERT_EQ(loaded.value().size(), 1u);
    EXPECT_EQ(loaded.value()[0].event_id, "bad-1");
    EXPECT_EQ(loaded.value()[0].replay_sequence, 7u);
}

TEST(InvalidEventQuarantineTest, PersistentDiskModeWritesJsonlManifestAndIndexAndReloads) {
    const auto unique_suffix = std::to_string(
        std::chrono::steady_clock::now().time_since_epoch().count());
    const auto temp_dir = std::filesystem::temp_directory_path() / ("lob_disp_q_" + unique_suffix);

    {
        InvalidEventQuarantine q(temp_dir.generic_string(), "disk_run_1");
        EXPECT_TRUE(q.is_persistent());

        InvalidEventRecord r1;
        r1.event_id = "bad-10";
        r1.replay_sequence = 10;
        r1.instrument_id = "MSFT.NASDAQ";
        r1.event_type = CanonicalEventType::Trade;
        r1.timestamp_ns = 123456;
        r1.error_code = "INVALID_PRICE";
        r1.failure_reason = "negative price";
        r1.source_id = "feed_a";
        r1.raw_payload_json = R"({"price":-1})";

        InvalidEventRecord r2 = r1;
        r2.event_id = "bad-11";
        r2.replay_sequence = 11;
        r2.error_code = "INVALID_QUANTITY";
        r2.failure_reason = "zero quantity";

        ASSERT_TRUE(q.quarantine(r1).ok());
        ASSERT_TRUE(q.quarantine(r2).ok());
        ASSERT_TRUE(q.flush().ok());

        EXPECT_TRUE(std::filesystem::exists(q.events_file_path()));
        EXPECT_TRUE(std::filesystem::exists(q.manifest_path()));
        EXPECT_TRUE(std::filesystem::exists(q.index_path()));

        // Verify manifest JSON
        {
            std::ifstream mfs(q.manifest_path());
            const auto manifest = nlohmann::json::parse(mfs);
            EXPECT_EQ(manifest["run_id"], "disk_run_1");
            EXPECT_EQ(manifest["total_quarantined"], 2);
            EXPECT_EQ(manifest["schema_version"], InvalidEventQuarantine::kSchemaVersion);
            EXPECT_EQ(manifest["counts_by_reason"]["INVALID_PRICE"], 1);
            EXPECT_EQ(manifest["counts_by_reason"]["INVALID_QUANTITY"], 1);
        }

        // Verify index JSON
        {
            std::ifstream ifs(q.index_path());
            const auto idx = nlohmann::json::parse(ifs);
            EXPECT_EQ(idx["total_records"], 2);
            EXPECT_EQ(idx["by_event_id"]["bad-10"][0], 0);
            EXPECT_EQ(idx["by_event_id"]["bad-11"][0], 1);
            EXPECT_EQ(idx["by_replay_sequence"]["10"][0], 0);
            EXPECT_EQ(idx["by_reason"]["INVALID_PRICE"][0], 0);
        }

        // Reload from disk via a fresh quarantine instance
        InvalidEventQuarantine reader(temp_dir.generic_string(), "disk_run_1");
        const auto loaded = reader.load_quarantined_events();
        ASSERT_TRUE(loaded.ok());
        ASSERT_EQ(loaded.value().size(), 2u);
        EXPECT_EQ(loaded.value()[0].event_id, "bad-10");
        EXPECT_EQ(loaded.value()[0].event_type, CanonicalEventType::Trade);
        EXPECT_EQ(loaded.value()[1].event_id, "bad-11");
        EXPECT_EQ(loaded.value()[1].error_code, "INVALID_QUANTITY");
    }

    std::error_code ec;
    std::filesystem::remove_all(temp_dir, ec);
}

// --- EventDispatcher End-to-End Tests ---

TEST(EventDispatcherTest, HappyPathDeterministicOrderAndMetrics) {
    EventDispatchConfig cfg;
    cfg.quarantine_directory = "";
    EventDispatcher dispatcher(cfg);

    std::vector<std::string> log;
    auto h1 = std::make_shared<RecordingHandler>("h_low", &log);
    auto h2 = std::make_shared<RecordingHandler>("h_high", &log);

    ASSERT_TRUE(dispatcher.registry().register_handler(HandlerRegistration{
        "h_low", "LowPriority", {CanonicalEventType::AddOrder}, 10, true, h1}).ok());
    ASSERT_TRUE(dispatcher.registry().register_handler(HandlerRegistration{
        "h_high", "HighPriority", {CanonicalEventType::AddOrder}, 1, true, h2}).ok());

    const auto res = dispatcher.dispatch(make_valid_add_order("e1"), make_context(1));
    EXPECT_EQ(res.status, DispatchStatus::Success);
    EXPECT_EQ(res.handlers_invoked, 2u);
    EXPECT_EQ(res.handlers_succeeded, 2u);
    EXPECT_EQ(res.handlers_failed, 0u);
    EXPECT_FALSE(res.quarantined);
    EXPECT_FALSE(dispatcher.is_halted());

    ASSERT_EQ(log.size(), 2u);
    EXPECT_EQ(log[0], "h_high:e1");
    EXPECT_EQ(log[1], "h_low:e1");

    const auto snap = dispatcher.metrics();
    EXPECT_EQ(snap.total_received, 1u);
    EXPECT_EQ(snap.total_dispatched, 1u);
    EXPECT_EQ(snap.total_succeeded, 1u);
    EXPECT_EQ(snap.total_failed, 0u);
    EXPECT_EQ(snap.counts_by_handler.at("h_high"), 1u);
    EXPECT_EQ(snap.counts_by_handler.at("h_low"), 1u);
}

TEST(EventDispatcherTest, InvalidEventIsQuarantinedWithoutHaltingNormalFlow) {
    EventDispatchConfig cfg;
    cfg.quarantine_directory = "";
    cfg.enable_validation = true;
    EventDispatcher dispatcher(cfg);

    auto h = std::make_shared<RecordingHandler>("h1");
    ASSERT_TRUE(dispatcher.registry().register_handler(HandlerRegistration{
        "h1", "H1", {CanonicalEventType::AddOrder}, 1, true, h}).ok());

    auto bad = make_valid_add_order("bad-evt", 100, 0); // invalid quantity
    const auto r1 = dispatcher.dispatch(bad, make_context(1));
    EXPECT_EQ(r1.status, DispatchStatus::InvalidEventQuarantined);
    EXPECT_TRUE(r1.quarantined);
    EXPECT_FALSE(dispatcher.is_halted());
    EXPECT_EQ(h->call_count, 0);
    EXPECT_EQ(dispatcher.quarantine().summary().total_quarantined, 1u);

    const auto r2 = dispatcher.dispatch(make_valid_add_order("good-evt"), make_context(2));
    EXPECT_EQ(r2.status, DispatchStatus::Success);
    EXPECT_EQ(h->call_count, 1);
}

TEST(EventDispatcherTest, FailFastHaltsOnHandlerFailureAndResetRecovers) {
    EventDispatchConfig cfg;
    cfg.quarantine_directory = "";
    cfg.error_policy = ErrorPolicy::FailFast;
    EventDispatcher dispatcher(cfg);

    auto failing = std::make_shared<RecordingHandler>("h_fail", nullptr, true);
    ASSERT_TRUE(dispatcher.registry().register_handler(HandlerRegistration{
        "h_fail", "Failing", {CanonicalEventType::AddOrder}, 1, true, failing}).ok());

    const auto r1 = dispatcher.dispatch(make_valid_add_order("e1"), make_context(1));
    EXPECT_EQ(r1.status, DispatchStatus::HandlerFailed);
    EXPECT_EQ(r1.handlers_failed, 1u);
    EXPECT_TRUE(dispatcher.is_halted());
    EXPECT_EQ(dispatcher.error_manager().error_count(), 1u);

    const auto r2 = dispatcher.dispatch(make_valid_add_order("e2"), make_context(2));
    EXPECT_EQ(r2.status, DispatchStatus::Halted);

    dispatcher.reset();
    EXPECT_FALSE(dispatcher.is_halted());
    EXPECT_TRUE(failing->reset_called);
    EXPECT_EQ(dispatcher.error_manager().error_count(), 0u);
    EXPECT_EQ(dispatcher.metrics().total_received, 0u);
}

TEST(EventDispatcherTest, BackPressureBlocksAndFailFastHalts) {
    EventDispatchConfig cfg;
    cfg.quarantine_directory = "";
    cfg.back_pressure_policy = BackPressurePolicy::Block;
    cfg.high_watermark_queue_depth = 10;
    cfg.low_watermark_queue_depth = 2;
    EventDispatcher dispatcher(cfg);

    auto h = std::make_shared<RecordingHandler>("h1");
    ASSERT_TRUE(dispatcher.registry().register_handler(HandlerRegistration{
        "h1", "H1", {CanonicalEventType::AddOrder}, 1, true, h}).ok());

    (void)dispatcher.back_pressure().update_queue_depth(15);
    const auto blocked = dispatcher.dispatch(make_valid_add_order("e1"), make_context(1));
    EXPECT_EQ(blocked.status, DispatchStatus::BackPressureBlocked);
    EXPECT_FALSE(dispatcher.is_halted());
    EXPECT_EQ(h->call_count, 0);

    // Recover below low watermark
    (void)dispatcher.back_pressure().update_queue_depth(1);
    const auto ok_res = dispatcher.dispatch(make_valid_add_order("e2"), make_context(2));
    EXPECT_EQ(ok_res.status, DispatchStatus::Success);
    EXPECT_EQ(h->call_count, 1);

    // Now test BackPressurePolicy::FailFast
    cfg.back_pressure_policy = BackPressurePolicy::FailFast;
    EventDispatcher ff_dispatcher(cfg);
    (void)ff_dispatcher.back_pressure().update_queue_depth(20);
    const auto ff_res = ff_dispatcher.dispatch(make_valid_add_order("e3"), make_context(3));
    EXPECT_EQ(ff_res.status, DispatchStatus::BackPressureBlocked);
    EXPECT_TRUE(ff_dispatcher.is_halted());
}

TEST(EventDispatcherTest, UnhandledEventsRespectAllowFlagAndDispatchBatchWorks) {
    EventDispatchConfig cfg;
    cfg.quarantine_directory = "";
    cfg.allow_unhandled_events = false;
    EventDispatcher dispatcher(cfg);

    const auto r_unhandled = dispatcher.dispatch(make_valid_trade("t1"), make_context(1));
    EXPECT_EQ(r_unhandled.status, DispatchStatus::NoHandlerRegistered);
    EXPECT_EQ(dispatcher.metrics().total_unhandled, 1u);

    cfg.allow_unhandled_events = true;
    EventDispatcher permissive(cfg);
    const auto batch = permissive.dispatch_batch(
        {make_valid_trade("t1"), make_valid_trade("t2")},
        {make_context(1), make_context(2)});
    ASSERT_EQ(batch.size(), 2u);
    EXPECT_EQ(batch[0].status, DispatchStatus::Success);
    EXPECT_EQ(batch[1].status, DispatchStatus::Success);
    EXPECT_EQ(permissive.metrics().total_unhandled, 2u);
}

} // namespace
} // namespace lob::replay::dispatch
