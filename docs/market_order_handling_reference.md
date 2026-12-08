# M04.02 | Market Order Handling — API Reference

## Headers
- [market_order_types.hpp](file:///d:/HFTs/High-Performance%20Limit%20Order%20Book%20%26%20Execution%20Research%20Engine/src/matching_engine/market_order_handling/market_order_types.hpp) — `MarketExecutionStatus`, `TerminationReason`, `RemainderDecision`, `MarketOrderRequest`, `ExecutionVwap`, `MarketExecutionResult`
- [market_order_handler.hpp](file:///d:/HFTs/High-Performance%20Limit%20Order%20Book%20%26%20Execution%20Research%20Engine/src/matching_engine/market_order_handling/market_order_handler.hpp) — `MarketOrderHandler`

## Build, Test & Benchmark
```powershell
cmake --build build -j 16
ctest --test-dir build --output-on-failure
.\build\lob_market_order_benchmarks.exe --benchmark_min_time=0.2s
```
