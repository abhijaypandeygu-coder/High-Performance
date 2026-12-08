#include "replay/dispatch/event_dispatcher.hpp"

#include "ingestion/event_normalization/normalized_event.hpp"

#include <benchmark/benchmark.h>

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace {

using namespace lob::replay::dispatch;
using lob::ingestion::event_normalization::AddOrderEvent;
using lob::ingestion::event_normalization::CanonicalEventType;
using lob::ingestion::event_normalization::CanonicalSide;
using lob::ingestion::event_normalization::NormalizedMarketEvent;

class NoOpHandler final : public IEventHandler {
public:
    explicit NoOpHandler(std::string id) : id_(std::move(id)) {}

    std::string handler_id() const override { return id_; }
    std::string handler_name() const override { return id_; }

    HandlerResult handle_event(const NormalizedMarketEvent&, const EventContext&) override {
        ++count;
        return HandlerResult::success(0);
    }

    std::uint64_t count{0};

private:
    std::string id_;
};

std::vector<NormalizedMarketEvent> make_bench_events(std::size_t n) {
    std::vector<NormalizedMarketEvent> events;
    events.reserve(n);
    for (std::size_t i = 0; i < n; ++i) {
        NormalizedMarketEvent ev;
        ev.event_id = "ev";
        ev.event_type = CanonicalEventType::AddOrder;
        ev.primary_event_time_ns = 1'000'000'000LL + static_cast<std::int64_t>(i * 100);
        ev.source.source_id = "bench_src";
        ev.instrument_id = "AAPL";
        ev.symbol = "AAPL";
        ev.sequence.sequence_number = i + 1;
        AddOrderEvent payload;
        payload.order_id = "1001";
        payload.side = CanonicalSide::Buy;
        payload.price_ticks = 10000;
        payload.quantity_units = 100;
        ev.payload = std::move(payload);
        events.push_back(std::move(ev));
    }
    return events;
}

EventContext make_bench_context(std::uint64_t seq) {
    EventContext ctx;
    ctx.replay_sequence = seq;
    ctx.simulation_time_ns = 1'000'000'000LL + static_cast<std::int64_t>(seq * 100);
    ctx.event_time_ns = ctx.simulation_time_ns;
    ctx.replay_run_id = "bench";
    ctx.source_id = "bench_src";
    ctx.instrument_id = "AAPL";
    return ctx;
}

void BM_Dispatch_SingleHandler_100k(benchmark::State& state) {
    constexpr std::size_t kCount = 100'000;
    const auto events = make_bench_events(kCount);
    const auto ctx = make_bench_context(1);

    EventDispatchConfig cfg;
    cfg.enable_validation = false;
    EventDispatcher dispatcher(cfg);
    auto h1 = std::make_shared<NoOpHandler>("h1");
    (void)dispatcher.registry().register_handler(HandlerRegistration{"h1", "h1", {CanonicalEventType::AddOrder}, 1, true, h1});

    for (auto _ : state) {
        for (std::size_t i = 0; i < kCount; ++i) {
            auto res = dispatcher.dispatch(events[i], ctx);
            benchmark::DoNotOptimize(res);
        }
    }
    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()) * static_cast<std::int64_t>(kCount));
}

void BM_Dispatch_MultiHandler_100k(benchmark::State& state) {
    constexpr std::size_t kCount = 100'000;
    const auto events = make_bench_events(kCount);
    const auto ctx = make_bench_context(1);

    EventDispatchConfig cfg;
    cfg.enable_validation = false;
    EventDispatcher dispatcher(cfg);
    for (int h = 0; h < 3; ++h) {
        const std::string id = "h" + std::to_string(h);
        auto handler = std::make_shared<NoOpHandler>(id);
        (void)dispatcher.registry().register_handler(HandlerRegistration{id, id, {CanonicalEventType::AddOrder}, h, true, handler});
    }

    for (auto _ : state) {
        for (std::size_t i = 0; i < kCount; ++i) {
            auto res = dispatcher.dispatch(events[i], ctx);
            benchmark::DoNotOptimize(res);
        }
    }
    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()) * static_cast<std::int64_t>(kCount));
}

void BM_Dispatch_SingleHandler_1M(benchmark::State& state) {
    constexpr std::size_t kCount = 1'000'000;
    const auto events = make_bench_events(1024);
    const auto ctx = make_bench_context(1);

    EventDispatchConfig cfg;
    cfg.enable_validation = false;
    EventDispatcher dispatcher(cfg);
    auto h1 = std::make_shared<NoOpHandler>("h1");
    (void)dispatcher.registry().register_handler(HandlerRegistration{"h1", "h1", {CanonicalEventType::AddOrder}, 1, true, h1});

    for (auto _ : state) {
        for (std::size_t i = 0; i < kCount; ++i) {
            auto res = dispatcher.dispatch(events[i & 1023U], ctx);
            benchmark::DoNotOptimize(res);
        }
    }
    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()) * static_cast<std::int64_t>(kCount));
}

void BM_Dispatch_WithValidationAndMetrics_100k(benchmark::State& state) {
    constexpr std::size_t kCount = 100'000;
    const auto events = make_bench_events(kCount);
    const auto ctx = make_bench_context(1);

    EventDispatchConfig cfg;
    cfg.enable_validation = true;
    EventDispatcher dispatcher(cfg);
    auto h1 = std::make_shared<NoOpHandler>("h1");
    (void)dispatcher.registry().register_handler(HandlerRegistration{"h1", "h1", {CanonicalEventType::AddOrder}, 1, true, h1});

    for (auto _ : state) {
        for (std::size_t i = 0; i < kCount; ++i) {
            auto res = dispatcher.dispatch(events[i], ctx);
            benchmark::DoNotOptimize(res);
        }
    }
    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()) * static_cast<std::int64_t>(kCount));
}

void BM_Dispatch_BackPressureCheck_100k(benchmark::State& state) {
    constexpr std::size_t kCount = 100'000;
    EventDispatchConfig cfg;
    cfg.high_watermark_queue_depth = 1024;
    cfg.low_watermark_queue_depth = 256;
    BackPressureController bp(cfg);

    for (auto _ : state) {
        for (std::size_t i = 0; i < kCount; ++i) {
            const std::size_t depth = (i & 1023U);
            auto st = bp.evaluate(depth, false);
            benchmark::DoNotOptimize(st);
        }
    }
    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()) * static_cast<std::int64_t>(kCount));
}

BENCHMARK(BM_Dispatch_SingleHandler_100k);
BENCHMARK(BM_Dispatch_MultiHandler_100k);
BENCHMARK(BM_Dispatch_SingleHandler_1M);
BENCHMARK(BM_Dispatch_WithValidationAndMetrics_100k);
BENCHMARK(BM_Dispatch_BackPressureCheck_100k);

} // namespace

BENCHMARK_MAIN();
