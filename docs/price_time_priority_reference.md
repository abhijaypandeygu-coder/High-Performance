# M04.03 | Price-Time Priority — API Reference

## Headers
- [priority_types.hpp](file:///d:/HFTs/High-Performance%20Limit%20Order%20Book%20%26%20Execution%20Research%20Engine/src/matching_engine/price_time_priority/priority_types.hpp) — `PriorityMethod`, `ModificationEventType`, `PriorityDisposition`, `PriorityPolicyConfig`, `PriorityComparisonResult`, `PriorityAssignmentResult`
- [priority_sequence_allocator.hpp](file:///d:/HFTs/High-Performance%20Limit%20Order%20Book%20%26%20Execution%20Research%20Engine/src/matching_engine/price_time_priority/priority_sequence_allocator.hpp) — `PrioritySequenceAllocator`
- [order_priority_policy.hpp](file:///d:/HFTs/High-Performance%20Limit%20Order%20Book%20%26%20Execution%20Research%20Engine/src/matching_engine/price_time_priority/order_priority_policy.hpp) — `IOrderPriorityPolicy`, `PriceTimePriorityPolicy`, `PriorityPolicyFactory`
- [order_priority_engine.hpp](file:///d:/HFTs/High-Performance%20Limit%20Order%20Book%20%26%20Execution%20Research%20Engine/src/matching_engine/price_time_priority/order_priority_engine.hpp) — `OrderPriorityEngine`

## Build, Test & Benchmark
```powershell
cmake --build build -j 16
ctest --test-dir build --output-on-failure
.\build\lob_priority_benchmarks.exe --benchmark_min_time=0.2s
```
