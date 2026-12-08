# M04.01 | Limit Order Matching — API Reference

## Headers
- [matching_types.hpp](file:///d:/HFTs/High-Performance%20Limit%20Order%20Book%20%26%20Execution%20Research%20Engine/src/matching_engine/limit_order_matching/matching_types.hpp) — `TimeInForce`, `MatchingStatus`, `IncomingLimitOrder`, `PendingFill`, `MatchingResult`
- [limit_order_matcher.hpp](file:///d:/HFTs/High-Performance%20Limit%20Order%20Book%20%26%20Execution%20Research%20Engine/src/matching_engine/limit_order_matching/limit_order_matcher.hpp) — `LimitOrderMatcher`

## Build, Test & Benchmark
```powershell
cmake --build build -j 16
ctest --test-dir build --output-on-failure
.\build\lob_limit_matching_benchmarks.exe --benchmark_min_time=0.2s
```
