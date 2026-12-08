#include "replay/checkpointing/checkpoint_integrity.hpp"
#include "replay/checkpointing/checkpoint_restorer.hpp"
#include "replay/checkpointing/checkpoint_serializer.hpp"
#include "replay/checkpointing/checkpoint_state.hpp"
#include "replay/checkpointing/checkpoint_types.hpp"

#include <benchmark/benchmark.h>

#include <cstdint>
#include <string>
#include <vector>

namespace {

using namespace lob::replay::checkpointing;
using lob::ingestion::sources::Result;

BookSnapshot make_synthetic_book(std::size_t instruments, std::size_t levels_per_side, std::size_t orders_per_level) {
    BookSnapshot book;
    book.instruments.reserve(instruments);
    std::uint64_t next_id = 1;
    for (std::size_t i = 0; i < instruments; ++i) {
        InstrumentBookSnapshot inst;
        inst.instrument_id = "INST_" + std::to_string(i);
        inst.book_version = 100;
        inst.bids.reserve(levels_per_side);
        inst.asks.reserve(levels_per_side);
        for (std::size_t l = 0; l < levels_per_side; ++l) {
            PriceLevelSnapshot bid_lvl;
            bid_lvl.price_ticks = 10000 - static_cast<std::int64_t>(l * 5);
            PriceLevelSnapshot ask_lvl;
            ask_lvl.price_ticks = 10005 + static_cast<std::int64_t>(l * 5);
            for (std::size_t o = 0; o < orders_per_level; ++o) {
                bid_lvl.orders.push_back(BookOrderSnapshot{next_id++, 0, bid_lvl.price_ticks, 100, next_id});
                ask_lvl.orders.push_back(BookOrderSnapshot{next_id++, 1, ask_lvl.price_ticks, 100, next_id});
            }
            inst.bids.push_back(std::move(bid_lvl));
            inst.asks.push_back(std::move(ask_lvl));
        }
        book.instruments.push_back(std::move(inst));
    }
    return book;
}

CheckpointState make_state(std::size_t instruments, std::size_t levels_per_side, std::size_t orders_per_level) {
    CheckpointState state;
    state.book = make_synthetic_book(instruments, levels_per_side, orders_per_level);
    state.clock.simulation_timestamp_ns = 1'700'000'000'000LL;
    state.clock.mode = lob::replay::clock::ReplayMode{};
    state.clock.speed = lob::replay::clock::ReplaySpeed{};
    state.clock.state = lob::replay::clock::ReplayClockState::Paused;
    state.position.dataset_id = "bench_dataset";
    state.position.window_fingerprint = "bench_window_fp";
    state.position.processed_event_count = 500'000;
    state.position.last_processed_ordinal = 500'000;
    state.position.next_selected_cursor = 500'000;
    return state;
}

void BM_Checkpoint_Serialize(benchmark::State& state) {
    const auto instruments = static_cast<std::size_t>(state.range(0));
    const auto levels = static_cast<std::size_t>(state.range(1));
    const auto orders = static_cast<std::size_t>(state.range(2));
    const CheckpointState ckpt = make_state(instruments, levels, orders);
    BinaryCheckpointSerializer serializer;

    std::size_t last_bytes = 0;
    for (auto _ : state) {
        auto res = serializer.serialize_state(ckpt);
        last_bytes = res.value().size();
        benchmark::DoNotOptimize(res);
    }
    state.SetBytesProcessed(static_cast<std::int64_t>(state.iterations()) * static_cast<std::int64_t>(last_bytes));
}

void BM_Checkpoint_Deserialize(benchmark::State& state) {
    const auto instruments = static_cast<std::size_t>(state.range(0));
    const auto levels = static_cast<std::size_t>(state.range(1));
    const auto orders = static_cast<std::size_t>(state.range(2));
    const CheckpointState ckpt = make_state(instruments, levels, orders);
    BinaryCheckpointSerializer serializer;
    const auto bytes = serializer.serialize_state(ckpt).value();

    for (auto _ : state) {
        auto res = serializer.deserialize_state(bytes);
        benchmark::DoNotOptimize(res);
    }
    state.SetBytesProcessed(static_cast<std::int64_t>(state.iterations()) * static_cast<std::int64_t>(bytes.size()));
}

void BM_Checkpoint_Sha256(benchmark::State& state) {
    const auto instruments = static_cast<std::size_t>(state.range(0));
    const auto levels = static_cast<std::size_t>(state.range(1));
    const auto orders = static_cast<std::size_t>(state.range(2));
    const CheckpointState ckpt = make_state(instruments, levels, orders);
    BinaryCheckpointSerializer serializer;
    const auto bytes = serializer.serialize_state(ckpt).value();

    for (auto _ : state) {
        auto hash = CheckpointIntegrity::compute_sha256(bytes);
        benchmark::DoNotOptimize(hash);
    }
    state.SetBytesProcessed(static_cast<std::int64_t>(state.iterations()) * static_cast<std::int64_t>(bytes.size()));
}

BENCHMARK(BM_Checkpoint_Serialize)
    ->Args({1, 10, 2})   // Small
    ->Args({4, 25, 5})   // Medium
    ->Args({8, 50, 10}); // Large

BENCHMARK(BM_Checkpoint_Deserialize)
    ->Args({1, 10, 2})   // Small
    ->Args({4, 25, 5})   // Medium
    ->Args({8, 50, 10}); // Large

BENCHMARK(BM_Checkpoint_Sha256)
    ->Args({1, 10, 2})   // Small
    ->Args({4, 25, 5})   // Medium
    ->Args({8, 50, 10}); // Large

} // namespace

BENCHMARK_MAIN();
