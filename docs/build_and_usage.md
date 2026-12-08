# Build & Usage Guide

## Prerequisites
- CMake >= 3.20
- C++20 compiler (tested with GCC 16.1.0 MinGW-W64 / Ninja 1.13.2)
- Internet access on first configure (for `FetchContent`: `nlohmann/json`, `fmt`, `spdlog`, `googletest`, `googlebenchmark`)
- Optional for Parquet (`-DLOB_ENABLE_PARQUET=ON`): Apache Arrow & Parquet C++ installed in `third_party/arrow-install` (or system `CMAKE_PREFIX_PATH`)

## Build & Test
```powershell
cmake -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DLOB_ENABLE_PARQUET=ON -DCMAKE_PREFIX_PATH="$PWD/third_party/arrow-install"
cmake --build build -j 16
ctest --test-dir build --output-on-failure
```

## Run Benchmarks
```powershell
.\build\lob_benchmarks.exe
```

## Generate Sample Parquet Fixture
```powershell
python scripts/generate_sample_parquet.py
```

## Known Limitations & Extension Points
- **External providers**: `IProviderAdapter` and `MockProviderAdapter` implement the full lifecycle, capability metadata, credential env-var loading, pagination, rate-limit, and reconnect contracts. Real providers (Databento, Kite Connect, Alpaca) can be added by subclassing `IProviderAdapter` and registering a factory with `SourceRegistry`.
- **Concurrent source reading**: `SourceRegistry` currently provides `run_sequential` for deterministic replay; concurrent per-source reader threads can be added on top of `IMarketDataSource` instances since each adapter has no global mutable state.
