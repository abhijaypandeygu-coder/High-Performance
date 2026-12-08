# M03.03 | Order Queue Management — API Reference

## Headers
- [priority_key.hpp](file:///d:/HFTs/High-Performance%20Limit%20Order%20Book%20%26%20Execution%20Research%20Engine/src/order_book/queues/priority_key.hpp) — `PriorityKey`, `VenuePriorityPolicy`
- [order_handle.hpp](file:///d:/HFTs/High-Performance%20Limit%20Order%20Book%20%26%20Execution%20Research%20Engine/src/order_book/queues/order_handle.hpp) — `OrderHandle`, `OrderQueueError`, `OrderQueueOpResult`
- [order_node.hpp](file:///d:/HFTs/High-Performance%20Limit%20Order%20Book%20%26%20Execution%20Research%20Engine/src/order_book/queues/order_node.hpp) — `RestingOrder`, `OrderView`
- [order_queue.hpp](file:///d:/HFTs/High-Performance%20Limit%20Order%20Book%20%26%20Execution%20Research%20Engine/src/order_book/queues/order_queue.hpp) — `OrderQueue`
- [order_index.hpp](file:///d:/HFTs/High-Performance%20Limit%20Order%20Book%20%26%20Execution%20Research%20Engine/src/order_book/queues/order_index.hpp) — `OrderIndex`
- [order_queue_manager.hpp](file:///d:/HFTs/High-Performance%20Limit%20Order%20Book%20%26%20Execution%20Research%20Engine/src/order_book/queues/order_queue_manager.hpp) — `OrderQueueManager`

## Build, Test & Benchmark
```powershell
cmake --build build -j 16
ctest --test-dir build --output-on-failure
.\build\lob_queue_benchmarks.exe --benchmark_min_time=0.2s
```
