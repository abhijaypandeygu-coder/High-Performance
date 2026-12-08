#include "replay/checkpointing/checkpoint_interfaces.hpp"
#include "replay/checkpointing/checkpoint_manager.hpp"
#include "replay/checkpointing/checkpoint_state.hpp"
#include "replay/checkpointing/checkpoint_types.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <string>
#include <vector>

namespace {

using namespace lob::replay::checkpointing;
using lob::ingestion::sources::ErrorCategory;
using lob::ingestion::sources::ErrorSeverity;
using lob::ingestion::sources::Result;
using lob::ingestion::sources::SourceError;
using lob::replay::clock::ReplayClockState;
using lob::replay::clock::ReplayMode;
using lob::replay::clock::ReplaySpeed;

struct SyntheticEvent {
    enum class Kind { Add, Cancel, Modify };
    std::uint64_t ordinal{0};
    std::int64_t timestamp_ns{0};
    std::string instrument_id;
    Kind kind{Kind::Add};
    std::uint8_t side{0}; // 0 = bid, 1 = ask
    std::int64_t price_ticks{0};
    std::uint64_t order_id{0};
    std::int64_t qty{0};
};

class SimulatedReplayEngine final : public IReplayStateProvider, public IReplayPositionProvider {
public:
    SimulatedReplayEngine(std::string dataset_id, std::string window_fp)
        : dataset_id_(std::move(dataset_id)), window_fp_(std::move(window_fp)) {
        clock_.simulation_timestamp_ns = 0;
        clock_.mode = ReplayMode{};
        clock_.speed = ReplaySpeed{};
        clock_.state = ReplayClockState::Ready;

        position_.dataset_id = dataset_id_;
        position_.window_fingerprint = window_fp_;
    }

    InMemoryBookAdapter& book_adapter() { return book_; }
    const InMemoryBookAdapter& book_adapter() const { return book_; }

    const ReplayClockSnapshot& clock() const noexcept { return clock_; }
    const ReplayPositionSnapshot& position() const noexcept { return position_; }

    void run_stream(const std::vector<SyntheticEvent>& events, std::size_t max_events_to_process) {
        clock_.state = ReplayClockState::Running;
        std::size_t processed_this_run = 0;
        while (position_.next_selected_cursor < events.size() &&
               processed_this_run < max_events_to_process) {
            apply_event(events[position_.next_selected_cursor]);
            ++position_.next_selected_cursor;
            ++position_.selected_stream_position;
            ++position_.processed_event_count;
            ++processed_this_run;
        }
        if (position_.next_selected_cursor >= events.size()) {
            clock_.state = ReplayClockState::Completed;
        } else {
            clock_.state = ReplayClockState::Paused;
        }
    }

    Result<ReplayClockSnapshot> capture_clock_snapshot() const override {
        return Result<ReplayClockSnapshot>::success(clock_);
    }

    Result<bool> restore_clock_snapshot(const ReplayClockSnapshot& snapshot) override {
        clock_ = snapshot;
        return Result<bool>::success(true);
    }

    Result<ReplayPositionSnapshot> capture_position_snapshot() const override {
        return Result<ReplayPositionSnapshot>::success(position_);
    }

    Result<bool> restore_position_snapshot(const ReplayPositionSnapshot& snapshot) override {
        position_ = snapshot;
        return Result<bool>::success(true);
    }

private:
    void apply_event(const SyntheticEvent& ev) {
        clock_.simulation_timestamp_ns = ev.timestamp_ns;
        position_.last_processed_ordinal = ev.ordinal;

        BookSnapshot snap = book_.current_snapshot();
        auto& inst = find_or_create_instrument(snap, ev.instrument_id);
        auto& levels = (ev.side == 0) ? inst.bids : inst.asks;

        if (ev.kind == SyntheticEvent::Kind::Add) {
            auto* lvl = find_or_create_level(levels, ev.price_ticks, ev.side == 0);
            BookOrderSnapshot order;
            order.order_id = ev.order_id;
            order.side = ev.side;
            order.price_ticks = ev.price_ticks;
            order.remaining_qty = ev.qty;
            order.queue_seq = ++next_queue_seq_;
            lvl->orders.push_back(order);
        } else if (ev.kind == SyntheticEvent::Kind::Modify) {
            for (auto& lvl : levels) {
                for (auto& ord : lvl.orders) {
                    if (ord.order_id == ev.order_id) {
                        ord.remaining_qty = ev.qty;
                    }
                }
            }
        } else if (ev.kind == SyntheticEvent::Kind::Cancel) {
            for (auto it = levels.begin(); it != levels.end();) {
                auto& orders = it->orders;
                orders.erase(
                    std::remove_if(orders.begin(), orders.end(), [&](const BookOrderSnapshot& o) {
                        return o.order_id == ev.order_id;
                    }),
                    orders.end());
                if (orders.empty()) {
                    it = levels.erase(it);
                } else {
                    ++it;
                }
            }
        }
        ++inst.book_version;
        book_.set_snapshot(std::move(snap));
    }

    static InstrumentBookSnapshot& find_or_create_instrument(
        BookSnapshot& snap, const std::string& id) {
        for (auto& inst : snap.instruments) {
            if (inst.instrument_id == id) {
                return inst;
            }
        }
        InstrumentBookSnapshot created;
        created.instrument_id = id;
        snap.instruments.push_back(std::move(created));
        return snap.instruments.back();
    }

    static PriceLevelSnapshot* find_or_create_level(
        std::vector<PriceLevelSnapshot>& levels, std::int64_t price_ticks, bool is_bid) {
        for (auto& lvl : levels) {
            if (lvl.price_ticks == price_ticks) {
                return &lvl;
            }
        }
        PriceLevelSnapshot created;
        created.price_ticks = price_ticks;
        levels.push_back(std::move(created));
        std::sort(levels.begin(), levels.end(), [is_bid](const PriceLevelSnapshot& a, const PriceLevelSnapshot& b) {
            return is_bid ? (a.price_ticks > b.price_ticks) : (a.price_ticks < b.price_ticks);
        });
        for (auto& lvl : levels) {
            if (lvl.price_ticks == price_ticks) {
                return &lvl;
            }
        }
        return &levels.back();
    }

    std::string dataset_id_;
    std::string window_fp_;
    InMemoryBookAdapter book_;
    ReplayClockSnapshot clock_;
    ReplayPositionSnapshot position_;
    std::uint64_t next_queue_seq_{0};
};

std::vector<SyntheticEvent> make_deterministic_stream() {
    std::vector<SyntheticEvent> events;
    events.reserve(120);
    std::uint64_t next_order_id = 1000;
    for (std::uint64_t i = 0; i < 120; ++i) {
        SyntheticEvent ev;
        ev.ordinal = i + 1;
        ev.timestamp_ns = 1'000'000'000LL + static_cast<std::int64_t>(i * 50'000);
        ev.instrument_id = (i % 3 == 0) ? "MSFT" : "AAPL";
        ev.side = static_cast<std::uint8_t>(i % 2);
        ev.price_ticks = (ev.side == 0)
            ? (10000 - static_cast<std::int64_t>(i % 5) * 10)
            : (10010 + static_cast<std::int64_t>(i % 5) * 10);

        if (i > 20 && i % 7 == 0) {
            ev.kind = SyntheticEvent::Kind::Cancel;
            ev.order_id = 1000 + (i - 10);
        } else if (i > 15 && i % 5 == 0) {
            ev.kind = SyntheticEvent::Kind::Modify;
            ev.order_id = 1000 + (i - 6);
            ev.qty = 250;
        } else {
            ev.kind = SyntheticEvent::Kind::Add;
            ev.order_id = next_order_id++;
            ev.qty = 100 + static_cast<std::int64_t>(i % 10) * 10;
        }
        events.push_back(std::move(ev));
    }
    return events;
}

void assert_books_equal(const BookSnapshot& a, const BookSnapshot& b) {
    ASSERT_EQ(a.instruments.size(), b.instruments.size());
    for (std::size_t i = 0; i < a.instruments.size(); ++i) {
        const auto& ia = a.instruments[i];
        const auto& ib = b.instruments[i];
        EXPECT_EQ(ia.instrument_id, ib.instrument_id);
        ASSERT_EQ(ia.bids.size(), ib.bids.size());
        ASSERT_EQ(ia.asks.size(), ib.asks.size());
        for (std::size_t j = 0; j < ia.bids.size(); ++j) {
            EXPECT_EQ(ia.bids[j].price_ticks, ib.bids[j].price_ticks);
            ASSERT_EQ(ia.bids[j].orders.size(), ib.bids[j].orders.size());
            for (std::size_t k = 0; k < ia.bids[j].orders.size(); ++k) {
                EXPECT_EQ(ia.bids[j].orders[k].order_id, ib.bids[j].orders[k].order_id);
                EXPECT_EQ(ia.bids[j].orders[k].remaining_qty, ib.bids[j].orders[k].remaining_qty);
                EXPECT_EQ(ia.bids[j].orders[k].price_ticks, ib.bids[j].orders[k].price_ticks);
                EXPECT_EQ(ia.bids[j].orders[k].side, ib.bids[j].orders[k].side);
            }
        }
        for (std::size_t j = 0; j < ia.asks.size(); ++j) {
            EXPECT_EQ(ia.asks[j].price_ticks, ib.asks[j].price_ticks);
            ASSERT_EQ(ia.asks[j].orders.size(), ib.asks[j].orders.size());
            for (std::size_t k = 0; k < ia.asks[j].orders.size(); ++k) {
                EXPECT_EQ(ia.asks[j].orders[k].order_id, ib.asks[j].orders[k].order_id);
                EXPECT_EQ(ia.asks[j].orders[k].remaining_qty, ib.asks[j].orders[k].remaining_qty);
                EXPECT_EQ(ia.asks[j].orders[k].price_ticks, ib.asks[j].orders[k].price_ticks);
                EXPECT_EQ(ia.asks[j].orders[k].side, ib.asks[j].orders[k].side);
            }
        }
    }
}

class DeterministicRecoveryTest : public ::testing::Test {
protected:
    void SetUp() override {
        temp_dir_ = std::filesystem::temp_directory_path() / "lob_ckpt_recovery_test";
        std::filesystem::remove_all(temp_dir_);
        std::filesystem::create_directories(temp_dir_);
    }

    void TearDown() override {
        std::filesystem::remove_all(temp_dir_);
    }

    CheckpointConfig make_config() const {
        CheckpointConfig cfg;
        cfg.enabled = true;
        cfg.checkpoint_dir = temp_dir_.string();
        cfg.interval_mode = CheckpointIntervalMode::EventCount;
        cfg.event_interval = 60;
        cfg.max_retained_checkpoints = 4;
        cfg.strict_compatibility = true;
        cfg.failure_policy = CheckpointFailurePolicy::StopReplay;
        return cfg;
    }

    ReplayCompatibilityContext make_context() const {
        ReplayCompatibilityContext ctx;
        ctx.dataset_id = "nasdaq_itch_sample";
        ctx.dataset_fingerprint = "fp_dataset_001";
        ctx.replay_config_fingerprint = "fp_replay_001";
        ctx.ordering_policy_id = "strict_fifo";
        ctx.ordering_config_fingerprint = "fp_order_001";
        ctx.window_config_fingerprint = "fp_window_001";
        ctx.book_schema_version = 1;
        return ctx;
    }

    std::filesystem::path temp_dir_;
};

TEST_F(DeterministicRecoveryTest, UninterruptedVsRestoredReplayExactEquivalence) {
    const auto events = make_deterministic_stream();
    const auto ctx = make_context();
    const auto cfg = make_config();

    // 1. Baseline uninterrupted run
    SimulatedReplayEngine baseline(ctx.dataset_id, ctx.window_config_fingerprint);
    baseline.run_stream(events, events.size());
    ASSERT_EQ(baseline.clock().state, ReplayClockState::Completed);
    ASSERT_EQ(baseline.position().processed_event_count, events.size());

    // 2. Mid-stream run + checkpoint
    SimulatedReplayEngine primary(ctx.dataset_id, ctx.window_config_fingerprint);
    primary.run_stream(events, 57);
    ASSERT_EQ(primary.position().processed_event_count, 57U);

    CheckpointManager primary_mgr(
        cfg, "run_recovery_1", ctx,
        &primary.book_adapter(), &primary, &primary);

    CheckpointRequest req;
    req.reason = "mid_stream_recovery_test";
    auto ckpt_res = primary_mgr.create_checkpoint(req);
    ASSERT_TRUE(ckpt_res.ok()) << ckpt_res.error().message;
    const std::string ckpt_id = ckpt_res.value().info.checkpoint_id;

    // 3. Fresh engine + restore + resume to completion
    SimulatedReplayEngine restored(ctx.dataset_id, ctx.window_config_fingerprint);
    CheckpointManager restore_mgr(
        cfg, "run_recovery_1", ctx,
        &restored.book_adapter(), &restored, &restored);

    auto restore_res = restore_mgr.restore_checkpoint(ckpt_id, ctx);
    ASSERT_TRUE(restore_res.ok()) << restore_res.error().message;
    EXPECT_EQ(restored.position().processed_event_count, 57U);

    restored.run_stream(events, events.size());

    // 4. Verify exact equivalence
    assert_books_equal(baseline.book_adapter().current_snapshot(), restored.book_adapter().current_snapshot());
    EXPECT_EQ(baseline.position().processed_event_count, restored.position().processed_event_count);
    EXPECT_EQ(baseline.position().last_processed_ordinal, restored.position().last_processed_ordinal);
    EXPECT_EQ(baseline.clock().simulation_timestamp_ns, restored.clock().simulation_timestamp_ns);
    EXPECT_EQ(baseline.clock().state, restored.clock().state);
}

TEST_F(DeterministicRecoveryTest, FailureInjectionCorruptPayloadDoesNotMutateLiveState) {
    const auto events = make_deterministic_stream();
    const auto ctx = make_context();
    const auto cfg = make_config();

    SimulatedReplayEngine primary(ctx.dataset_id, ctx.window_config_fingerprint);
    primary.run_stream(events, 40);

    CheckpointManager mgr(cfg, "run_corrupt", ctx, &primary.book_adapter(), &primary, &primary);
    CheckpointRequest req;
    auto ckpt_res = mgr.create_checkpoint(req);
    ASSERT_TRUE(ckpt_res.ok());

    // Corrupt state.bin on disk
    std::filesystem::path state_bin;
    for (const auto& entry : std::filesystem::recursive_directory_iterator(temp_dir_)) {
        if (entry.is_regular_file() && entry.path().filename() == "state.bin") {
            state_bin = entry.path();
            break;
        }
    }
    ASSERT_TRUE(std::filesystem::exists(state_bin));
    {
        std::fstream fs(state_bin, std::ios::binary | std::ios::in | std::ios::out);
        ASSERT_TRUE(fs.is_open());
        fs.seekp(16, std::ios::beg);
        char byte = 0;
        fs.read(&byte, 1);
        byte ^= static_cast<char>(0xFF);
        fs.seekp(16, std::ios::beg);
        fs.write(&byte, 1);
    }

    SimulatedReplayEngine target(ctx.dataset_id, ctx.window_config_fingerprint);
    CheckpointManager restore_mgr(cfg, "run_corrupt", ctx, &target.book_adapter(), &target, &target);
    auto restore_res = restore_mgr.restore_checkpoint(ckpt_res.value().info.checkpoint_id, ctx);
    EXPECT_FALSE(restore_res.ok());
    EXPECT_EQ(target.position().processed_event_count, 0U);
    EXPECT_TRUE(target.book_adapter().current_snapshot().instruments.empty());
}

TEST_F(DeterministicRecoveryTest, FailureInjectionIncompatibleContextRejected) {
    const auto events = make_deterministic_stream();
    const auto ctx = make_context();
    const auto cfg = make_config();

    SimulatedReplayEngine primary(ctx.dataset_id, ctx.window_config_fingerprint);
    primary.run_stream(events, 20);

    CheckpointManager mgr(cfg, "run_incompat", ctx, &primary.book_adapter(), &primary, &primary);
    CheckpointRequest req;
    auto ckpt_res = mgr.create_checkpoint(req);
    ASSERT_TRUE(ckpt_res.ok());

    ReplayCompatibilityContext wrong_ctx = ctx;
    wrong_ctx.dataset_id = "other_dataset";

    SimulatedReplayEngine target(wrong_ctx.dataset_id, wrong_ctx.window_config_fingerprint);
    CheckpointManager restore_mgr(cfg, "run_incompat", wrong_ctx, &target.book_adapter(), &target, &target);
    auto restore_res = restore_mgr.restore_checkpoint(ckpt_res.value().info.checkpoint_id, wrong_ctx);
    EXPECT_FALSE(restore_res.ok());
}

TEST_F(DeterministicRecoveryTest, FailurePolicyHandlingOnProviderError) {
    struct FailingBookProvider final : public IBookSnapshotProvider {
        Result<BookSnapshot> capture_book_snapshot() const override {
            SourceError err;
            err.code = "INTERNAL_ERROR";
            err.category = ErrorCategory::Internal;
            err.severity = ErrorSeverity::FatalSource;
            err.message = "injected book capture failure";
            return Result<BookSnapshot>::failure(err);
        }
        Result<bool> restore_book_snapshot(const BookSnapshot&) override {
            return Result<bool>::success(true);
        }
    };

    const auto ctx = make_context();
    SimulatedReplayEngine engine(ctx.dataset_id, ctx.window_config_fingerprint);
    FailingBookProvider failing_book;

    auto cfg = make_config();
    cfg.failure_policy = CheckpointFailurePolicy::PauseAndReport;

    CheckpointManager mgr(cfg, "run_policy", ctx, &failing_book, &engine, &engine);
    CheckpointRequest req;
    auto res = mgr.create_checkpoint(req);
    EXPECT_FALSE(res.ok());
    EXPECT_TRUE(mgr.should_pause_replay());
    EXPECT_FALSE(mgr.should_stop_replay());
    EXPECT_FALSE(mgr.failure_log().empty());
}

} // namespace
