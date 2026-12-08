#include <benchmark/benchmark.h>

#include "matching_engine/venue_policy/venue_policy_engine.hpp"

using namespace lob::order_book::sides;
using namespace lob::matching_engine::venue_policy;

static void BM_VenuePolicy_SubmissionValidation(benchmark::State& state) {
    auto prof = VenueProfileLoader::load_from_file("config/matching/venue_profile_sim_a.json");
    VenuePolicyEngine engine(prof.profile);
    PolicyOrderContext ctx{1, "AAPL", VenueOrderType::Limit, VenueTif::GTC, BookSide::Bid,
                           10000, 50, 100, std::nullopt, "", {"ACC_1", "T1", "S1"}};
    for (auto _ : state) {
        benchmark::DoNotOptimize(engine.validate_submission(ctx));
    }
    state.SetItemsProcessed(state.iterations());
}
BENCHMARK(BM_VenuePolicy_SubmissionValidation);

static void BM_VenuePolicy_StpEvaluation(benchmark::State& state) {
    auto prof = VenueProfileLoader::load_from_file("config/matching/venue_profile_sim_a.json");
    VenuePolicyEngine engine(prof.profile);
    PolicyOrderContext agg{1, "AAPL", VenueOrderType::Limit, VenueTif::GTC, BookSide::Bid,
                           10000, 50, 100, std::nullopt, "", {"ACC_1", "T1", "S1"}};
    PolicyOrderContext rest{2, "AAPL", VenueOrderType::Limit, VenueTif::GTC, BookSide::Ask,
                            10000, 50, 90, std::nullopt, "", {"ACC_2", "T2", "S2"}};
    for (auto _ : state) {
        benchmark::DoNotOptimize(engine.evaluate_stp(agg, rest, 50));
    }
    state.SetItemsProcessed(state.iterations());
}
BENCHMARK(BM_VenuePolicy_StpEvaluation);

BENCHMARK_MAIN();
