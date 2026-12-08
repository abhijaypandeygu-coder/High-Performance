# M03.05 | Book Snapshot & Restoration — API Reference

## Headers
- [book_snapshot.hpp](file:///d:/HFTs/High-Performance%20Limit%20Order%20Book%20%26%20Execution%20Research%20Engine/src/order_book/snapshot/book_snapshot.hpp)
- [state_version_manager.hpp](file:///d:/HFTs/High-Performance%20Limit%20Order%20Book%20%26%20Execution%20Research%20Engine/src/order_book/snapshot/state_version_manager.hpp)
- [snapshot_builder.hpp](file:///d:/HFTs/High-Performance%20Limit%20Order%20Book%20%26%20Execution%20Research%20Engine/src/order_book/snapshot/snapshot_builder.hpp)
- [snapshot_serializer.hpp](file:///d:/HFTs/High-Performance%20Limit%20Order%20Book%20%26%20Execution%20Research%20Engine/src/order_book/snapshot/snapshot_serializer.hpp)
- [snapshot_loader.hpp](file:///d:/HFTs/High-Performance%20Limit%20Order%20Book%20%26%20Execution%20Research%20Engine/src/order_book/snapshot/snapshot_loader.hpp)
- [snapshot_validator.hpp](file:///d:/HFTs/High-Performance%20Limit%20Order%20Book%20%26%20Execution%20Research%20Engine/src/order_book/snapshot/snapshot_validator.hpp)
- [book_restorer.hpp](file:///d:/HFTs/High-Performance%20Limit%20Order%20Book%20%26%20Execution%20Research%20Engine/src/order_book/snapshot/book_restorer.hpp)
- [snapshot_manager.hpp](file:///d:/HFTs/High-Performance%20Limit%20Order%20Book%20%26%20Execution%20Research%20Engine/src/order_book/snapshot/snapshot_manager.hpp)

## Build, Test & Benchmark
```powershell
cmake --build build -j 16
ctest --test-dir build --output-on-failure
.\build\lob_snapshot_benchmarks.exe --benchmark_min_time=0.2s
```
