# M03.04 | Order Book Queries — API Reference

## Headers
- [query_types.hpp](file:///d:/HFTs/High-Performance%20Limit%20Order%20Book%20%26%20Execution%20Research%20Engine/src/order_book/queries/query_types.hpp) — `BookMarketState`, `DepthSide`, `BookQueryError`, `BestPriceView`, `DepthLevelView`, `MarketDepthView`, `MidPrice`, `SpreadResult`, `MidPriceResult`, `QuantityResult`, `DepthResult`, `BookSummary`
- [order_book_queries.hpp](file:///d:/HFTs/High-Performance%20Limit%20Order%20Book%20%26%20Execution%20Research%20Engine/src/order_book/queries/order_book_queries.hpp) — `OrderBookQueries`

## Build, Test & Benchmark
```powershell
cmake --build build -j 16
ctest --test-dir build --output-on-failure
.\build\lob_query_benchmarks.exe --benchmark_min_time=0.2s
```
