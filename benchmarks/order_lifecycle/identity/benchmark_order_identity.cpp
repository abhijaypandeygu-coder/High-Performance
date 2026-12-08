#include <benchmark/benchmark.h>

#include "order_lifecycle/identity/order_identity_manager.hpp"

using namespace lob::order_lifecycle::identity;

static void BM_OrderIdentity_RegisterAndLookup(benchmark::State& state) {
    const auto n = static_cast<int>(state.range(0));
    for (auto _ : state) {
        OrderIdentityManager mgr;
        for (int i = 1; i <= n; ++i) {
            auto r = mgr.register_order({"C1", "ACC1", "S1", "SES1", "ORD_" + std::to_string(i)}, i);
            benchmark::DoNotOptimize(mgr.find_by_internal_id(*r.internal_id));
        }
    }
    state.SetItemsProcessed(state.iterations() * n);
}
BENCHMARK(BM_OrderIdentity_RegisterAndLookup)->Arg(100)->Arg(1000)->Arg(10000);

static void BM_OrderIdentity_VenueLookup(benchmark::State& state) {
    OrderIdentityManager mgr;
    for (int i = 1; i <= 1000; ++i) {
        auto r = mgr.register_order({"C1", "ACC1", "S1", "SES1", "ORD_" + std::to_string(i)}, i);
        mgr.register_venue_id(*r.internal_id, {"SIM", "SES1", "V_" + std::to_string(i), VenueIdStatus::Assigned, i});
    }
    int idx = 1;
    for (auto _ : state) {
        benchmark::DoNotOptimize(mgr.resolve_venue_id("SIM", "SES1", "V_" + std::to_string((idx % 1000) + 1)));
        ++idx;
    }
    state.SetItemsProcessed(state.iterations());
}
BENCHMARK(BM_OrderIdentity_VenueLookup);

BENCHMARK_MAIN();
