cmake_minimum_required(VERSION 3.20)
project(lob_research_engine VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

option(LOB_BUILD_TESTS "Build unit and integration tests" ON)
option(LOB_BUILD_BENCHMARKS "Build performance benchmarks" ON)
option(LOB_ENABLE_PARQUET "Enable Apache Arrow / Parquet C++ adapter" OFF)

include(FetchContent)

# nlohmann/json
FetchContent_Declare(
    nlohmann_json
    GIT_REPOSITORY https://github.com/nlohmann/json.git
    GIT_TAG v3.11.3
    GIT_SHALLOW TRUE
)

# fmt
FetchContent_Declare(
    fmt
    GIT_REPOSITORY https://github.com/fmtlib/fmt.git
    GIT_TAG 11.0.2
    GIT_SHALLOW TRUE
)

# spdlog (use external fmt)
set(SPDLOG_FMT_EXTERNAL ON CACHE BOOL "" FORCE)
FetchContent_Declare(
    spdlog
    GIT_REPOSITORY https://github.com/gabime/spdlog.git
    GIT_TAG v1.15.0
    GIT_SHALLOW TRUE
)

FetchContent_MakeAvailable(nlohmann_json fmt spdlog)

if(LOB_BUILD_TESTS)
    FetchContent_Declare(
        googletest
        GIT_REPOSITORY https://github.com/google/googletest.git
        GIT_TAG v1.15.2
        GIT_SHALLOW TRUE
    )
    set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
    FetchContent_MakeAvailable(googletest)
    enable_testing()
endif()

if(LOB_BUILD_BENCHMARKS)
    set(BENCHMARK_ENABLE_TESTING OFF CACHE BOOL "" FORCE)
    set(BENCHMARK_ENABLE_GTEST_TESTS OFF CACHE BOOL "" FORCE)
    set(BENCHMARK_ENABLE_WERROR OFF CACHE BOOL "" FORCE)
    FetchContent_Declare(
        googlebenchmark
        GIT_REPOSITORY https://github.com/google/benchmark.git
        GIT_TAG v1.9.1
        GIT_SHALLOW TRUE
    )
    FetchContent_MakeAvailable(googlebenchmark)
endif()

add_library(lob_ingestion_sources STATIC
    src/ingestion/sources/config/source_config.cpp
    src/ingestion/sources/registry/source_registry.cpp
    src/ingestion/sources/csv/csv_source.cpp
    src/ingestion/sources/parquet/parquet_source.cpp
    src/ingestion/sources/mapping/instrument_mapper.cpp
    src/ingestion/sources/synthetic/synthetic_source.cpp
    src/ingestion/sources/providers/mock_provider.cpp
)

target_include_directories(lob_ingestion_sources
    PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/src
)

target_link_libraries(lob_ingestion_sources
    PUBLIC
        nlohmann_json::nlohmann_json
        fmt::fmt
        spdlog::spdlog
)

if(MSVC)
    target_compile_options(lob_ingestion_sources PRIVATE /W4 /WX)
else()
    target_compile_options(lob_ingestion_sources PRIVATE -Wall -Wextra -Wpedantic)
endif()

if(LOB_ENABLE_PARQUET)
    find_package(Arrow REQUIRED)
    find_package(Parquet REQUIRED)
    target_compile_definitions(lob_ingestion_sources PUBLIC LOB_HAS_PARQUET=1)
    target_link_libraries(lob_ingestion_sources PUBLIC Arrow::arrow_static Parquet::parquet_static)
endif()

add_library(lob_ingestion_validation STATIC
    src/ingestion/validation/config/validation_config.cpp
    src/ingestion/validation/schema/schema_registry.cpp
    src/ingestion/validation/schema/schema_loader.cpp
    src/ingestion/validation/rules/event_action_rule.cpp
    src/ingestion/validation/rules/required_field_rule.cpp
    src/ingestion/validation/rules/data_type_rule.cpp
    src/ingestion/validation/rules/order_side_rule.cpp
    src/ingestion/validation/rules/price_quantity_rule.cpp
    src/ingestion/validation/rules/tick_size_rule.cpp
    src/ingestion/validation/rules/lot_size_rule.cpp
    src/ingestion/validation/rules/cross_field_rule.cpp
    src/ingestion/validation/engine/schema_validation_engine.cpp
    src/ingestion/validation/quarantine/quarantine_manager.cpp
    src/ingestion/validation/metrics/validation_metrics.cpp
)

target_include_directories(lob_ingestion_validation
    PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/src
)

target_link_libraries(lob_ingestion_validation
    PUBLIC
        lob_ingestion_sources
)

if(MSVC)
    target_compile_options(lob_ingestion_validation PRIVATE /W4 /WX)
else()
    target_compile_options(lob_ingestion_validation PRIVATE -Wall -Wextra -Wpedantic)
endif()

add_library(lob_ingestion_timestamps STATIC
    src/ingestion/timestamps/config/timestamp_config.cpp
    src/ingestion/timestamps/extraction/exchange_timestamp_extractor.cpp
    src/ingestion/timestamps/extraction/receive_timestamp_extractor.cpp
    src/ingestion/timestamps/ingestion_clock/ingestion_clock.cpp
    src/ingestion/timestamps/conversion/timestamp_unit_converter.cpp
    src/ingestion/timestamps/conversion/timezone_converter.cpp
    src/ingestion/timestamps/validation/timestamp_consistency_validator.cpp
    src/ingestion/timestamps/metrics/timestamp_metrics.cpp
    src/ingestion/timestamps/engine/timestamp_normalization_engine.cpp
)

target_include_directories(lob_ingestion_timestamps
    PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/src
)

target_link_libraries(lob_ingestion_timestamps
    PUBLIC
        lob_ingestion_validation
)

if(MSVC)
    target_compile_options(lob_ingestion_timestamps PRIVATE /W4 /WX)
else()
    target_compile_options(lob_ingestion_timestamps PRIVATE -Wall -Wextra -Wpedantic)
endif()

add_library(lob_ingestion_sequence_integrity STATIC
    src/ingestion/sequence_integrity/sequence_config.cpp
    src/ingestion/sequence_integrity/sequence_parser.cpp
    src/ingestion/sequence_integrity/sequence_scope_resolver.cpp
    src/ingestion/sequence_integrity/event_fingerprint.cpp
    src/ingestion/sequence_integrity/duplicate_detector.cpp
    src/ingestion/sequence_integrity/sequence_gap_detector.cpp
    src/ingestion/sequence_integrity/out_of_order_detector.cpp
    src/ingestion/sequence_integrity/continuity_validator.cpp
    src/ingestion/sequence_integrity/recovery_marker_manager.cpp
    src/ingestion/sequence_integrity/incomplete_interval_tracker.cpp
    src/ingestion/sequence_integrity/sequence_integrity_metrics.cpp
    src/ingestion/sequence_integrity/sequence_integrity_reporter.cpp
    src/ingestion/sequence_integrity/sequence_integrity_coordinator.cpp
)

target_include_directories(lob_ingestion_sequence_integrity
    PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/src
)

target_link_libraries(lob_ingestion_sequence_integrity
    PUBLIC
        lob_ingestion_timestamps
)

if(MSVC)
    target_compile_options(lob_ingestion_sequence_integrity PRIVATE /W4 /WX)
else()
    target_compile_options(lob_ingestion_sequence_integrity PRIVATE -Wall -Wextra -Wpedantic)
endif()

add_library(lob_ingestion_event_normalization STATIC
    src/ingestion/event_normalization/mapping_profile_registry.cpp
    src/ingestion/event_normalization/instrument_id_resolver.cpp
    src/ingestion/event_normalization/side_normalizer.cpp
    src/ingestion/event_normalization/price_normalizer.cpp
    src/ingestion/event_normalization/price_tick_converter.cpp
    src/ingestion/event_normalization/quantity_unit_converter.cpp
    src/ingestion/event_normalization/event_type_mapper.cpp
    src/ingestion/event_normalization/add_order_mapper.cpp
    src/ingestion/event_normalization/cancel_order_mapper.cpp
    src/ingestion/event_normalization/modify_order_mapper.cpp
    src/ingestion/event_normalization/trade_event_mapper.cpp
    src/ingestion/event_normalization/depth_snapshot_mapper.cpp
    src/ingestion/event_normalization/normalized_event_validator.cpp
    src/ingestion/event_normalization/event_normalization_metrics.cpp
    src/ingestion/event_normalization/event_normalization_reporter.cpp
    src/ingestion/event_normalization/event_normalization_coordinator.cpp
)

target_include_directories(lob_ingestion_event_normalization
    PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/src
)

target_link_libraries(lob_ingestion_event_normalization
    PUBLIC
        lob_ingestion_sequence_integrity
)

if(MSVC)
    target_compile_options(lob_ingestion_event_normalization PRIVATE /W4 /WX)
else()
    target_compile_options(lob_ingestion_event_normalization PRIVATE -Wall -Wextra -Wpedantic)
endif()

add_library(lob_ingestion_data_quality STATIC
    src/ingestion/data_quality/ingestion_run_tracker.cpp
    src/ingestion/data_quality/record_count_aggregator.cpp
    src/ingestion/data_quality/rejection_report_builder.cpp
    src/ingestion/data_quality/sequence_gap_report_builder.cpp
    src/ingestion/data_quality/duplicate_event_report_builder.cpp
    src/ingestion/data_quality/timestamp_anomaly_report_builder.cpp
    src/ingestion/data_quality/source_coverage_analyzer.cpp
    src/ingestion/data_quality/sha256.cpp
    src/ingestion/data_quality/configuration_snapshot_manager.cpp
    src/ingestion/data_quality/data_quality_assessment_engine.cpp
    src/ingestion/data_quality/dataset_manifest_generator.cpp
    src/ingestion/data_quality/report_persistence_manager.cpp
    src/ingestion/data_quality/data_quality_coordinator.cpp
)

target_include_directories(lob_ingestion_data_quality
    PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/src
)

target_link_libraries(lob_ingestion_data_quality
    PUBLIC
        lob_ingestion_event_normalization
)

if(MSVC)
    target_compile_options(lob_ingestion_data_quality PRIVATE /W4 /WX)
else()
    target_compile_options(lob_ingestion_data_quality PRIVATE -Wall -Wextra -Wpedantic)
endif()

add_library(lob_replay_ordering STATIC
    src/replay/ordering/ordering_config.cpp
    src/replay/ordering/source_priority_resolver.cpp
    src/replay/ordering/event_tie_breaker.cpp
    src/replay/ordering/ordering_diagnostics.cpp
    src/replay/ordering/sequence_ordering_policy.cpp
    src/replay/ordering/timestamp_ordering_policy.cpp
    src/replay/ordering/composite_ordering_policy.cpp
    src/replay/ordering/event_order_validator.cpp
    src/replay/ordering/deterministic_sequence_assigner.cpp
    src/replay/ordering/ordering_engine.cpp
)

target_include_directories(lob_replay_ordering
    PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/src
)

target_link_libraries(lob_replay_ordering
    PUBLIC
        lob_ingestion_data_quality
)

if(MSVC)
    target_compile_options(lob_replay_ordering PRIVATE /W4 /WX)
else()
    target_compile_options(lob_replay_ordering PRIVATE -Wall -Wextra -Wpedantic)
endif()

add_library(lob_replay_clock STATIC
    src/replay/clock/steady_wall_clock_provider.cpp
    src/replay/clock/fake_wall_clock_provider.cpp
    src/replay/clock/replay_clock_state_machine.cpp
    src/replay/clock/replay_clock_config.cpp
    src/replay/clock/simulation_time_manager.cpp
    src/replay/clock/replay_speed_controller.cpp
    src/replay/clock/replay_pacer.cpp
    src/replay/clock/step_controller.cpp
    src/replay/clock/replay_clock_diagnostics.cpp
    src/replay/clock/replay_clock.cpp
)

target_include_directories(lob_replay_clock
    PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/src
)

target_link_libraries(lob_replay_clock
    PUBLIC
        lob_replay_ordering
)

if(MSVC)
    target_compile_options(lob_replay_clock PRIVATE /W4 /WX)
else()
    target_compile_options(lob_replay_clock PRIVATE -Wall -Wextra -Wpedantic)
endif()

add_library(lob_replay_window STATIC
    src/replay/window/replay_window_diagnostics.cpp
    src/replay/window/replay_window_config.cpp
    src/replay/window/replay_window_validator.cpp
    src/replay/window/timestamp_range_filter.cpp
    src/replay/window/instrument_filter.cpp
    src/replay/window/event_type_filter.cpp
    src/replay/window/custom_window_selector.cpp
    src/replay/window/bounded_event_selector.cpp
    src/replay/window/replay_interval_manager.cpp
    src/replay/window/replay_window_controller.cpp
)
target_include_directories(lob_replay_window
    PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/src
)
target_link_libraries(lob_replay_window
    PUBLIC
        lob_replay_clock
)

if(MSVC)
    target_compile_options(lob_replay_window PRIVATE /W4 /WX)
else()
    target_compile_options(lob_replay_window PRIVATE -Wall -Wextra -Wpedantic)
endif()

add_library(lob_replay_checkpointing STATIC
    src/replay/checkpointing/checkpoint_config.cpp
    src/replay/checkpointing/checkpoint_integrity.cpp
    src/replay/checkpointing/checkpoint_serializer.cpp
    src/replay/checkpointing/checkpoint_storage.cpp
    src/replay/checkpointing/checkpoint_scheduler.cpp
    src/replay/checkpointing/checkpoint_validator.cpp
    src/replay/checkpointing/checkpoint_restorer.cpp
    src/replay/checkpointing/checkpoint_manager.cpp
)
target_include_directories(lob_replay_checkpointing
    PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/src
)
target_link_libraries(lob_replay_checkpointing
    PUBLIC
        lob_replay_window
)

if(MSVC)
    target_compile_options(lob_replay_checkpointing PRIVATE /W4 /WX)
else()
    target_compile_options(lob_replay_checkpointing PRIVATE -Wall -Wextra -Wpedantic)
endif()

add_library(lob_replay_dispatch STATIC
    src/replay/dispatch/event_dispatch_config.cpp
    src/replay/dispatch/event_handler_registry.cpp
    src/replay/dispatch/event_router.cpp
    src/replay/dispatch/error_policy_manager.cpp
    src/replay/dispatch/handler_error_manager.cpp
    src/replay/dispatch/event_processing_metrics.cpp
    src/replay/dispatch/back_pressure_controller.cpp
    src/replay/dispatch/event_execution_engine.cpp
    src/replay/dispatch/invalid_event_validator.cpp
    src/replay/dispatch/invalid_event_quarantine.cpp
    src/replay/dispatch/event_dispatcher.cpp
)
target_include_directories(lob_replay_dispatch
    PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/src
)
target_link_libraries(lob_replay_dispatch
    PUBLIC
        lob_replay_checkpointing
)

if(MSVC)
    target_compile_options(lob_replay_dispatch PRIVATE /W4 /WX)
else()
    target_compile_options(lob_replay_dispatch PRIVATE -Wall -Wextra -Wpedantic)
endif()

add_library(lob_replay_diagnostics STATIC
    src/replay/diagnostics/configuration_fingerprint.cpp
    src/replay/diagnostics/diagnostic_config.cpp
    src/replay/diagnostics/diagnostic_serializer.cpp
    src/replay/diagnostics/diagnostic_storage.cpp
    src/replay/diagnostics/event_accounting.cpp
    src/replay/diagnostics/handler_exception_tracker.cpp
    src/replay/diagnostics/replay_configuration_store.cpp
    src/replay/diagnostics/replay_diagnostics_manager.cpp
    src/replay/diagnostics/replay_execution_summary.cpp
    src/replay/diagnostics/replay_lag_calculator.cpp
    src/replay/diagnostics/replay_speed_calculator.cpp
    src/replay/diagnostics/replay_timing_diagnostics.cpp
    src/replay/diagnostics/skipped_event_tracker.cpp
)
target_include_directories(lob_replay_diagnostics
    PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/src
)
target_link_libraries(lob_replay_diagnostics
    PUBLIC
        lob_replay_dispatch
)

if(MSVC)
    target_compile_options(lob_replay_diagnostics PRIVATE /W4 /WX)
else()
    target_compile_options(lob_replay_diagnostics PRIVATE -Wall -Wextra -Wpedantic)
endif()

if(LOB_BUILD_TESTS)
    add_executable(lob_unit_tests
        tests/unit/test_core_interfaces.cpp
        tests/unit/test_csv_source.cpp
        tests/unit/test_parquet_source.cpp
        tests/unit/test_instrument_mapper.cpp
        tests/unit/test_synthetic_source.cpp
        tests/unit/test_provider_adapter.cpp
    )
    target_link_libraries(lob_unit_tests
        PRIVATE
            lob_ingestion_sources
            GTest::gtest_main
    )
    add_test(NAME lob_unit_tests COMMAND lob_unit_tests)

    add_executable(lob_integration_tests
        tests/integration/test_multi_source_ingestion.cpp
    )
    target_link_libraries(lob_integration_tests
        PRIVATE
            lob_ingestion_sources
            GTest::gtest_main
    )
    add_test(NAME lob_integration_tests COMMAND lob_integration_tests)

    add_executable(lob_validation_unit_tests
        tests/unit/validation/test_validation_contracts.cpp
        tests/unit/validation/test_validation_rules.cpp
        tests/unit/validation/test_quarantine_and_metrics.cpp
    )
    target_link_libraries(lob_validation_unit_tests
        PRIVATE
            lob_ingestion_validation
            GTest::gtest_main
    )
    add_test(NAME lob_validation_unit_tests COMMAND lob_validation_unit_tests)

    add_executable(lob_validation_integration_tests
        tests/integration/validation/test_validation_pipeline_integration.cpp
    )
    target_link_libraries(lob_validation_integration_tests
        PRIVATE
            lob_ingestion_validation
            GTest::gtest_main
    )
    add_test(NAME lob_validation_integration_tests COMMAND lob_validation_integration_tests)

    add_executable(lob_timestamp_unit_tests
        tests/unit/timestamps/test_timestamp_normalization.cpp
    )
    target_link_libraries(lob_timestamp_unit_tests
        PRIVATE
            lob_ingestion_timestamps
            GTest::gtest_main
    )
    add_test(NAME lob_timestamp_unit_tests COMMAND lob_timestamp_unit_tests)

    add_executable(lob_timestamp_integration_tests
        tests/integration/timestamps/test_timestamp_pipeline_integration.cpp
    )
    target_link_libraries(lob_timestamp_integration_tests
        PRIVATE
            lob_ingestion_timestamps
            GTest::gtest_main
    )
    add_test(NAME lob_timestamp_integration_tests COMMAND lob_timestamp_integration_tests)

    add_executable(lob_sequence_unit_tests
        tests/unit/sequence_integrity/test_sequence_parser_and_scope.cpp
        tests/unit/sequence_integrity/test_sequence_detectors.cpp
        tests/unit/sequence_integrity/test_recovery_and_intervals.cpp
    )
    target_link_libraries(lob_sequence_unit_tests
        PRIVATE
            lob_ingestion_sequence_integrity
            GTest::gtest_main
    )
    add_test(NAME lob_sequence_unit_tests COMMAND lob_sequence_unit_tests)

    add_executable(lob_sequence_integration_tests
        tests/integration/sequence_integrity/test_sequence_integrity_integration.cpp
    )
    target_link_libraries(lob_sequence_integration_tests
        PRIVATE
            lob_ingestion_sequence_integrity
            GTest::gtest_main
    )
    add_test(NAME lob_sequence_integration_tests COMMAND lob_sequence_integration_tests)

    add_executable(lob_event_norm_unit_tests
        tests/unit/event_normalization/test_core_instrument_and_side.cpp
        tests/unit/event_normalization/test_price_and_quantity.cpp
        tests/unit/event_normalization/test_event_mappers.cpp
    )
    target_link_libraries(lob_event_norm_unit_tests
        PRIVATE
            lob_ingestion_event_normalization
            GTest::gtest_main
    )
    add_test(NAME lob_event_norm_unit_tests COMMAND lob_event_norm_unit_tests)

    add_executable(lob_event_norm_integration_tests
        tests/integration/event_normalization/test_event_normalization_integration.cpp
    )
    target_link_libraries(lob_event_norm_integration_tests
        PRIVATE
            lob_ingestion_event_normalization
            GTest::gtest_main
    )
    add_test(NAME lob_event_norm_integration_tests COMMAND lob_event_norm_integration_tests)

    add_executable(lob_data_quality_unit_tests
        tests/unit/data_quality/test_data_quality_reporting.cpp
    )
    target_link_libraries(lob_data_quality_unit_tests
        PRIVATE
            lob_ingestion_data_quality
            GTest::gtest_main
    )
    add_test(NAME lob_data_quality_unit_tests COMMAND lob_data_quality_unit_tests)

    add_executable(lob_data_quality_integration_tests
        tests/integration/data_quality/test_data_quality_integration.cpp
    )
    target_link_libraries(lob_data_quality_integration_tests
        PRIVATE
            lob_ingestion_data_quality
            GTest::gtest_main
    )
    add_test(NAME lob_data_quality_integration_tests COMMAND lob_data_quality_integration_tests)

    add_executable(lob_ordering_unit_tests
        tests/replay/ordering/test_ordering_core.cpp
        tests/replay/ordering/test_ordering_policies.cpp
        tests/replay/ordering/test_order_validation_and_determinism.cpp
    )
    target_link_libraries(lob_ordering_unit_tests
        PRIVATE
            lob_replay_ordering
            GTest::gtest_main
    )
    add_test(NAME lob_ordering_unit_tests COMMAND lob_ordering_unit_tests)

    add_executable(lob_ordering_integration_tests
        tests/replay/ordering/test_ordering_integration.cpp
    )
    target_link_libraries(lob_ordering_integration_tests
        PRIVATE
            lob_replay_ordering
            GTest::gtest_main
    )
    add_test(NAME lob_ordering_integration_tests COMMAND lob_ordering_integration_tests)

    add_executable(lob_clock_unit_tests
        tests/replay/clock/test_clock_core_and_state_machine.cpp
        tests/replay/clock/test_pacing_and_sim_time.cpp
        tests/replay/clock/test_step_pause_resume.cpp
    )
    target_link_libraries(lob_clock_unit_tests
        PRIVATE
            lob_replay_clock
            GTest::gtest_main
    )
    add_test(NAME lob_clock_unit_tests COMMAND lob_clock_unit_tests)

    add_executable(lob_clock_integration_tests
        tests/replay/clock/test_replay_clock_integration.cpp
    )
    target_link_libraries(lob_clock_integration_tests
        PRIVATE
            lob_replay_clock
            GTest::gtest_main
    )
    add_test(NAME lob_clock_integration_tests COMMAND lob_clock_integration_tests)

    add_executable(lob_window_unit_tests
        tests/replay/window/test_window_config_and_validation.cpp
        tests/replay/window/test_window_filters.cpp
        tests/replay/window/test_window_selectors_and_intervals.cpp
    )
    target_link_libraries(lob_window_unit_tests
        PRIVATE
            lob_replay_window
            GTest::gtest_main
    )
    add_test(NAME lob_window_unit_tests COMMAND lob_window_unit_tests)

    add_executable(lob_window_integration_tests
        tests/replay/window/test_replay_window_integration.cpp
    )
    target_link_libraries(lob_window_integration_tests
        PRIVATE
            lob_replay_window
            GTest::gtest_main
    )
    add_test(NAME lob_window_integration_tests COMMAND lob_window_integration_tests)

    add_executable(lob_checkpoint_unit_tests
        tests/replay/checkpointing/test_checkpoint_model_and_config.cpp
        tests/replay/checkpointing/test_checkpoint_serialization_and_storage.cpp
        tests/replay/checkpointing/test_checkpoint_scheduler_and_validation.cpp
    )
    target_link_libraries(lob_checkpoint_unit_tests
        PRIVATE
            lob_replay_checkpointing
            GTest::gtest_main
    )
    add_test(NAME lob_checkpoint_unit_tests COMMAND lob_checkpoint_unit_tests)

    add_executable(lob_checkpoint_recovery_tests
        tests/replay/checkpointing/test_deterministic_recovery.cpp
    )
    target_link_libraries(lob_checkpoint_recovery_tests
        PRIVATE
            lob_replay_checkpointing
            GTest::gtest_main
    )
    add_test(NAME lob_checkpoint_recovery_tests COMMAND lob_checkpoint_recovery_tests)

    add_executable(lob_dispatch_unit_tests
        tests/replay/dispatch/test_dispatch_registry_and_routing.cpp
        tests/replay/dispatch/test_execution_backpressure_and_errors.cpp
        tests/replay/dispatch/test_quarantine_and_dispatcher.cpp
    )
    target_link_libraries(lob_dispatch_unit_tests
        PRIVATE
            lob_replay_dispatch
            GTest::gtest_main
    )
    add_test(NAME lob_dispatch_unit_tests COMMAND lob_dispatch_unit_tests)

    add_executable(lob_dispatch_integration_tests
        tests/replay/dispatch/test_dispatch_integration_and_checkpoint.cpp
    )
    target_link_libraries(lob_dispatch_integration_tests
        PRIVATE
            lob_replay_dispatch
            GTest::gtest_main
    )
    add_test(NAME lob_dispatch_integration_tests COMMAND lob_dispatch_integration_tests)

    add_executable(lob_diagnostics_unit_tests
        tests/replay/diagnostics/test_accounting_and_exceptions.cpp
        tests/replay/diagnostics/test_timing_and_lag.cpp
        tests/replay/diagnostics/test_summary_config_and_storage.cpp
    )
    target_link_libraries(lob_diagnostics_unit_tests
        PRIVATE
            lob_replay_diagnostics
            GTest::gtest_main
    )
    add_test(NAME lob_diagnostics_unit_tests COMMAND lob_diagnostics_unit_tests)

    add_executable(lob_diagnostics_integration_tests
        tests/replay/diagnostics/test_deterministic_diagnostics_integration.cpp
    )
    target_link_libraries(lob_diagnostics_integration_tests
        PRIVATE
            lob_replay_diagnostics
            GTest::gtest_main
    )
    add_test(NAME lob_diagnostics_integration_tests COMMAND lob_diagnostics_integration_tests)
endif()

if(LOB_BUILD_BENCHMARKS)
    add_executable(lob_benchmarks
        benchmarks/source_benchmarks.cpp
    )
    target_link_libraries(lob_benchmarks
        PRIVATE
            lob_ingestion_sources
            benchmark::benchmark
    )

    add_executable(lob_validation_benchmarks
        benchmarks/validation_benchmarks.cpp
    )
    target_link_libraries(lob_validation_benchmarks
        PRIVATE
            lob_ingestion_validation
            benchmark::benchmark
    )

    add_executable(lob_timestamp_benchmarks
        benchmarks/timestamp_benchmarks.cpp
    )
    target_link_libraries(lob_timestamp_benchmarks
        PRIVATE
            lob_ingestion_timestamps
            benchmark::benchmark
    )

    add_executable(lob_sequence_benchmarks
        benchmarks/benchmark_sequence_integrity.cpp
    )
    target_link_libraries(lob_sequence_benchmarks
        PRIVATE
            lob_ingestion_sequence_integrity
            benchmark::benchmark
    )

    add_executable(lob_event_norm_benchmarks
        benchmarks/benchmark_event_normalization.cpp
    )
    target_link_libraries(lob_event_norm_benchmarks
        PRIVATE
            lob_ingestion_event_normalization
            benchmark::benchmark
    )

    add_executable(lob_data_quality_benchmarks
        benchmarks/benchmark_data_quality_reporting.cpp
    )
    target_link_libraries(lob_data_quality_benchmarks
        PRIVATE
            lob_ingestion_data_quality
            benchmark::benchmark
    )

    add_executable(lob_ordering_benchmarks
        benchmarks/ordering/benchmark_ordering.cpp
    )
    target_link_libraries(lob_ordering_benchmarks
        PRIVATE
            lob_replay_ordering
            benchmark::benchmark
    )

    add_executable(lob_clock_benchmarks
        benchmarks/replay/clock/benchmark_replay_clock.cpp
    )
    target_link_libraries(lob_clock_benchmarks
        PRIVATE
            lob_replay_clock
            benchmark::benchmark
    )

    add_executable(lob_window_benchmarks
        benchmarks/replay/window/benchmark_replay_window.cpp
    )
    target_link_libraries(lob_window_benchmarks
        PRIVATE
            lob_replay_window
            benchmark::benchmark
    )

    add_executable(lob_checkpoint_benchmarks
        benchmarks/replay/checkpointing/benchmark_checkpointing.cpp
    )
    target_link_libraries(lob_checkpoint_benchmarks
        PRIVATE
            lob_replay_checkpointing
            benchmark::benchmark
    )

    add_executable(lob_dispatch_benchmarks
        benchmarks/replay/dispatch/benchmark_event_dispatching.cpp
    )
    target_link_libraries(lob_dispatch_benchmarks
        PRIVATE
            lob_replay_dispatch
            benchmark::benchmark
    )

    add_executable(lob_diagnostics_benchmarks
        benchmarks/replay/diagnostics/benchmark_replay_diagnostics.cpp
    )
    target_link_libraries(lob_diagnostics_benchmarks
        PRIVATE
            lob_replay_diagnostics
            benchmark::benchmark
    )
endif()

# ==============================================================================
# M03.01 | Bid-Side & Ask-Side Management
# ==============================================================================
add_library(lob_order_book_sides STATIC
    src/order_book/sides/bid_side.cpp
    src/order_book/sides/ask_side.cpp
)
target_include_directories(lob_order_book_sides
    PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/src
)
target_compile_features(lob_order_book_sides PUBLIC cxx_std_20)

if(LOB_BUILD_TESTS)
    add_executable(lob_side_unit_tests
        tests/order_book/sides/test_bid_side.cpp
        tests/order_book/sides/test_ask_side.cpp
        tests/order_book/sides/test_side_independence.cpp
        tests/order_book/sides/test_side_properties.cpp
    )
    target_link_libraries(lob_side_unit_tests
        PRIVATE
            lob_order_book_sides
            GTest::gtest_main
    )
    add_test(NAME lob_side_unit_tests COMMAND lob_side_unit_tests)
endif()

if(LOB_BUILD_BENCHMARKS)
    add_executable(lob_side_benchmarks
        benchmarks/order_book/benchmark_side_management.cpp
    )
    target_link_libraries(lob_side_benchmarks
        PRIVATE
            lob_order_book_sides
            benchmark::benchmark
    )
endif()

# ==============================================================================
# M03.02 | Price-Level Management
# ==============================================================================
add_library(lob_order_book_levels STATIC
    src/order_book/levels/price_level_manager.cpp
    src/order_book/levels/price_level_validation.cpp
)
target_link_libraries(lob_order_book_levels
    PUBLIC
        lob_order_book_sides
)

if(LOB_BUILD_TESTS)
    add_executable(lob_level_unit_tests
        tests/order_book/levels/test_price_level_lifecycle_and_modification.cpp
        tests/order_book/levels/test_price_level_validation_and_properties.cpp
    )
    target_link_libraries(lob_level_unit_tests
        PRIVATE
            lob_order_book_levels
            GTest::gtest_main
    )
    add_test(NAME lob_level_unit_tests COMMAND lob_level_unit_tests)
endif()

if(LOB_BUILD_BENCHMARKS)
    add_executable(lob_level_benchmarks
        benchmarks/order_book/benchmark_price_level_management.cpp
    )
    target_link_libraries(lob_level_benchmarks
        PRIVATE
            lob_order_book_levels
            benchmark::benchmark
    )
endif()

# ==============================================================================
# M03.03 | Order Queue Management
# ==============================================================================
add_library(lob_order_book_queues STATIC
    src/order_book/queues/order_queue.cpp
    src/order_book/queues/order_index.cpp
    src/order_book/queues/order_queue_manager.cpp
)
target_link_libraries(lob_order_book_queues
    PUBLIC
        lob_order_book_levels
)

if(LOB_BUILD_TESTS)
    add_executable(lob_queue_unit_tests
        tests/order_book/queues/test_order_queue_and_handles.cpp
        tests/order_book/queues/test_order_queue_properties.cpp
    )
    target_link_libraries(lob_queue_unit_tests
        PRIVATE
            lob_order_book_queues
            GTest::gtest_main
    )
    add_test(NAME lob_queue_unit_tests COMMAND lob_queue_unit_tests)
endif()

if(LOB_BUILD_BENCHMARKS)
    add_executable(lob_queue_benchmarks
        benchmarks/order_book/benchmark_order_queue.cpp
    )
    target_link_libraries(lob_queue_benchmarks
        PRIVATE
            lob_order_book_queues
            benchmark::benchmark
    )
endif()

# ==============================================================================
# M03.04 | Order Book Queries
# ==============================================================================
add_library(lob_order_book_queries STATIC
    src/order_book/queries/order_book_queries.cpp
)
target_link_libraries(lob_order_book_queries
    PUBLIC
        lob_order_book_queues
)

if(LOB_BUILD_TESTS)
    add_executable(lob_query_unit_tests
        tests/order_book/queries/test_best_prices_spread_and_mid.cpp
        tests/order_book/queries/test_depth_and_visible_quantity.cpp
    )
    target_link_libraries(lob_query_unit_tests
        PRIVATE
            lob_order_book_queries
            GTest::gtest_main
    )
    add_test(NAME lob_query_unit_tests COMMAND lob_query_unit_tests)
endif()

if(LOB_BUILD_BENCHMARKS)
    add_executable(lob_query_benchmarks
        benchmarks/order_book/benchmark_order_book_queries.cpp
    )
    target_link_libraries(lob_query_benchmarks
        PRIVATE
            lob_order_book_queries
            benchmark::benchmark
    )
endif()

# ==============================================================================
# M03.05 | Book Snapshot & Restoration
# ==============================================================================
add_library(lob_order_book_snapshot STATIC
    src/order_book/snapshot/snapshot_builder.cpp
    src/order_book/snapshot/snapshot_serializer.cpp
    src/order_book/snapshot/snapshot_loader.cpp
    src/order_book/snapshot/snapshot_validator.cpp
    src/order_book/snapshot/book_restorer.cpp
    src/order_book/snapshot/snapshot_manager.cpp
)
target_link_libraries(lob_order_book_snapshot
    PUBLIC
        lob_order_book_queries
    PRIVATE
        lob_ingestion_data_quality
        nlohmann_json::nlohmann_json
)

if(LOB_BUILD_TESTS)
    add_executable(lob_snapshot_unit_tests
        tests/order_book/snapshot/test_snapshot_serialization_and_validation.cpp
        tests/order_book/snapshot/test_snapshot_round_trip_and_properties.cpp
    )
    target_link_libraries(lob_snapshot_unit_tests
        PRIVATE
            lob_order_book_snapshot
            GTest::gtest_main
    )
    add_test(NAME lob_snapshot_unit_tests COMMAND lob_snapshot_unit_tests)
endif()

if(LOB_BUILD_BENCHMARKS)
    add_executable(lob_snapshot_benchmarks
        benchmarks/order_book/benchmark_book_snapshot.cpp
    )
    target_link_libraries(lob_snapshot_benchmarks
        PRIVATE
            lob_order_book_snapshot
            benchmark::benchmark
    )
endif()

# ==============================================================================
# M03.06 | Book Invariant Validation
# ==============================================================================
add_library(lob_order_book_validation STATIC
    src/order_book/validation/book_invariant_validator.cpp
)
target_link_libraries(lob_order_book_validation
    PUBLIC
        lob_order_book_snapshot
)

if(LOB_BUILD_TESTS)
    add_executable(lob_book_invariant_unit_tests
        tests/order_book/validation/test_book_invariants_and_corruption.cpp
        tests/order_book/validation/test_randomized_invariants.cpp
    )
    target_link_libraries(lob_book_invariant_unit_tests
        PRIVATE
            lob_order_book_validation
            GTest::gtest_main
    )
    add_test(NAME lob_book_invariant_unit_tests COMMAND lob_book_invariant_unit_tests)
endif()

if(LOB_BUILD_BENCHMARKS)
    add_executable(lob_book_invariant_benchmarks
        benchmarks/order_book/benchmark_book_invariants.cpp
    )
    target_link_libraries(lob_book_invariant_benchmarks
        PRIVATE
            lob_order_book_validation
            benchmark::benchmark
    )
endif()

# ==============================================================================
# M04.01 | Limit Order Matching
# ==============================================================================
add_library(lob_matching_limit_order STATIC
    src/matching_engine/limit_order_matching/limit_order_matcher.cpp
)
target_link_libraries(lob_matching_limit_order
    PUBLIC
        lob_order_book_validation
)

if(LOB_BUILD_TESTS)
    add_executable(lob_limit_matching_unit_tests
        tests/matching_engine/limit_order_matching/test_limit_order_matching.cpp
        tests/matching_engine/limit_order_matching/test_randomized_limit_matching.cpp
    )
    target_link_libraries(lob_limit_matching_unit_tests
        PRIVATE
            lob_matching_limit_order
            GTest::gtest_main
    )
    add_test(NAME lob_limit_matching_unit_tests COMMAND lob_limit_matching_unit_tests)
endif()

if(LOB_BUILD_BENCHMARKS)
    add_executable(lob_limit_matching_benchmarks
        benchmarks/matching_engine/limit_order_matching/benchmark_limit_order_matching.cpp
    )
    target_link_libraries(lob_limit_matching_benchmarks
        PRIVATE
            lob_matching_limit_order
            benchmark::benchmark
    )
endif()

# ==============================================================================
# M04.02 | Market Order Handling
# ==============================================================================
add_library(lob_matching_market_order STATIC
    src/matching_engine/market_order_handling/market_order_handler.cpp
)
target_link_libraries(lob_matching_market_order
    PUBLIC
        lob_matching_limit_order
)

if(LOB_BUILD_TESTS)
    add_executable(lob_market_order_unit_tests
        tests/matching_engine/market_order_handling/test_market_order_execution.cpp
        tests/matching_engine/market_order_handling/test_randomized_market_orders.cpp
    )
    target_link_libraries(lob_market_order_unit_tests
        PRIVATE
            lob_matching_market_order
            GTest::gtest_main
    )
    add_test(NAME lob_market_order_unit_tests COMMAND lob_market_order_unit_tests)
endif()

if(LOB_BUILD_BENCHMARKS)
    add_executable(lob_market_order_benchmarks
        benchmarks/matching_engine/market_order_handling/benchmark_market_order_handling.cpp
    )
    target_link_libraries(lob_market_order_benchmarks
        PRIVATE
            lob_matching_market_order
            benchmark::benchmark
    )
endif()

# ==============================================================================
# M04.03 | Price-Time Priority
# ==============================================================================
add_library(lob_matching_priority STATIC
    src/matching_engine/price_time_priority/order_priority_policy.cpp
    src/matching_engine/price_time_priority/order_priority_engine.cpp
)
target_link_libraries(lob_matching_priority
    PUBLIC
        lob_matching_market_order
)

if(LOB_BUILD_TESTS)
    add_executable(lob_priority_unit_tests
        tests/matching_engine/price_time_priority/test_price_time_priority.cpp
        tests/matching_engine/price_time_priority/test_priority_determinism_and_integration.cpp
    )
    target_link_libraries(lob_priority_unit_tests
        PRIVATE
            lob_matching_priority
            GTest::gtest_main
    )
    add_test(NAME lob_priority_unit_tests COMMAND lob_priority_unit_tests)
endif()

if(LOB_BUILD_BENCHMARKS)
    add_executable(lob_priority_benchmarks
        benchmarks/matching_engine/price_time_priority/benchmark_price_time_priority.cpp
    )
    target_link_libraries(lob_priority_benchmarks
        PRIVATE
            lob_matching_priority
            benchmark::benchmark
    )
endif()

# ==============================================================================
# M04.04 | Partial & Multi-Fill Execution
# ==============================================================================
add_library(lob_matching_fill_accounting STATIC
    src/matching_engine/fill_accounting/execution_accounting_engine.cpp
)
target_link_libraries(lob_matching_fill_accounting
    PUBLIC
        lob_matching_priority
)

if(LOB_BUILD_TESTS)
    add_executable(lob_fill_accounting_unit_tests
        tests/matching_engine/fill_accounting/test_fill_accounting.cpp
        tests/matching_engine/fill_accounting/test_randomized_fill_accounting.cpp
    )
    target_link_libraries(lob_fill_accounting_unit_tests
        PRIVATE
            lob_matching_fill_accounting
            GTest::gtest_main
    )
    add_test(NAME lob_fill_accounting_unit_tests COMMAND lob_fill_accounting_unit_tests)
endif()

if(LOB_BUILD_BENCHMARKS)
    add_executable(lob_fill_accounting_benchmarks
        benchmarks/matching_engine/fill_accounting/benchmark_fill_accounting.cpp
    )
    target_link_libraries(lob_fill_accounting_benchmarks
        PRIVATE
            lob_matching_fill_accounting
            benchmark::benchmark
    )
endif()

# ==============================================================================
# M04.05 | Trade Generation
# ==============================================================================
add_library(lob_matching_trade_generation STATIC
    src/matching_engine/trade_generation/trade_generator.cpp
)
target_link_libraries(lob_matching_trade_generation
    PUBLIC
        lob_matching_fill_accounting
)

if(LOB_BUILD_TESTS)
    add_executable(lob_trade_generation_unit_tests
        tests/matching_engine/trade_generation/test_trade_generation.cpp
        tests/matching_engine/trade_generation/test_randomized_trade_generation.cpp
    )
    target_link_libraries(lob_trade_generation_unit_tests
        PRIVATE
            lob_matching_trade_generation
            GTest::gtest_main
    )
    add_test(NAME lob_trade_generation_unit_tests COMMAND lob_trade_generation_unit_tests)
endif()

if(LOB_BUILD_BENCHMARKS)
    add_executable(lob_trade_generation_benchmarks
        benchmarks/matching_engine/trade_generation/benchmark_trade_generation.cpp
    )
    target_link_libraries(lob_trade_generation_benchmarks
        PRIVATE
            lob_matching_trade_generation
            benchmark::benchmark
    )
endif()

# ==============================================================================
# M04.06 | Venue Policy Hooks
# ==============================================================================
add_library(lob_matching_venue_policy STATIC
    src/matching_engine/venue_policy/venue_profile.cpp
    src/matching_engine/venue_policy/venue_policy_engine.cpp
)
target_link_libraries(lob_matching_venue_policy
    PUBLIC
        lob_matching_trade_generation
    PRIVATE
        lob_ingestion_data_quality
        nlohmann_json::nlohmann_json
)

if(LOB_BUILD_TESTS)
    add_executable(lob_venue_policy_unit_tests
        tests/matching_engine/venue_policy/test_venue_policy_rules.cpp
        tests/matching_engine/venue_policy/test_venue_policy_integration.cpp
    )
    target_link_libraries(lob_venue_policy_unit_tests
        PRIVATE
            lob_matching_venue_policy
            GTest::gtest_main
    )
    add_test(
        NAME lob_venue_policy_unit_tests
        COMMAND lob_venue_policy_unit_tests
        WORKING_DIRECTORY ${CMAKE_SOURCE_DIR}
    )
endif()

if(LOB_BUILD_BENCHMARKS)
    add_executable(lob_venue_policy_benchmarks
        benchmarks/matching_engine/venue_policy/benchmark_venue_policy.cpp
    )
    target_link_libraries(lob_venue_policy_benchmarks
        PRIVATE
            lob_matching_venue_policy
            benchmark::benchmark
    )
endif()

# ==============================================================================
# M05.01 | Order Identification
# ==============================================================================
add_library(lob_order_lifecycle_identity STATIC
    src/order_lifecycle/identity/order_identity_manager.cpp
)
target_link_libraries(lob_order_lifecycle_identity
    PUBLIC
        lob_matching_venue_policy
    PRIVATE
        nlohmann_json::nlohmann_json
)

if(LOB_BUILD_TESTS)
    add_executable(lob_order_identity_unit_tests
        tests/order_lifecycle/identity/test_order_identification.cpp
        tests/order_lifecycle/identity/test_randomized_identity.cpp
    )
    target_link_libraries(lob_order_identity_unit_tests
        PRIVATE
            lob_order_lifecycle_identity
            GTest::gtest_main
    )
    add_test(NAME lob_order_identity_unit_tests COMMAND lob_order_identity_unit_tests)
endif()

if(LOB_BUILD_BENCHMARKS)
    add_executable(lob_order_identity_benchmarks
        benchmarks/order_lifecycle/identity/benchmark_order_identity.cpp
    )
    target_link_libraries(lob_order_identity_benchmarks
        PRIVATE
            lob_order_lifecycle_identity
            benchmark::benchmark
    )
endif()
