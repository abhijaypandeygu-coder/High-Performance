# M04.04 | Partial & Multi-Fill Execution — API Reference

## Headers
- [fill_accounting_types.hpp](file:///d:/HFTs/High-Performance%20Limit%20Order%20Book%20%26%20Execution%20Research%20Engine/src/matching_engine/fill_accounting/fill_accounting_types.hpp) — `AccountingError`, `FillRecord`, `OrderExecutionAccounting`, `ParentExecutionAccounting`, `FillApplicationResult`
- [execution_accounting_engine.hpp](file:///d:/HFTs/High-Performance%20Limit%20Order%20Book%20%26%20Execution%20Research%20Engine/src/matching_engine/fill_accounting/execution_accounting_engine.hpp) — `ExecutionAccountingEngine`

## Build, Test & Benchmark
```powershell
cmake --build build -j 16
ctest --test-dir build --output-on-failure
.\build\lob_fill_accounting_benchmarks.exe --benchmark_min_time=0.2s
```
