# Standalone-capable CMake project for the libray_api-based Ray driver.
# Built as part of the top-level build when the active compiler supports C++17,
# or standalone (required when the top-level compiler is too old):
#
#   cmake -S src/ray_api -B build-rayapi -DCMAKE_CXX_COMPILER=g++-12
#   cmake --build build-rayapi
#
# Two Ray-mandated details:
#   * libray_api is built with the pre-C++11 std::string ABI, so user code MUST
#     compile with -D_GLIBCXX_USE_CXX11_ABI=0 (Ray team's own template sets this;
#     without it ray::Init crashes). This also matches the curator library, which
#     is built with gcc 4.9 (old ABI), so both can link directly.
#   * config.address takes a literal "host:port" GCS address, not "auto".

cmake_minimum_required(VERSION 3.10)
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
    project(curator-ray-api LANGUAGES CXX)
    set(CMAKE_CXX_STANDARD 17)
    set(CMAKE_CXX_STANDARD_REQUIRED ON)
    set(CMAKE_CXX_EXTENSIONS OFF)
endif()

if(NOT CMAKE_CXX_STANDARD OR CMAKE_CXX_STANDARD LESS 17)
    set(CMAKE_CXX_STANDARD 17)
endif()
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Locate the ray-cpp package (pip install ray-cpp) unless RAY_CPP_HOME is given.
if(NOT RAY_CPP_HOME)
    execute_process(COMMAND python3 -c "import ray, os; print(os.path.join(os.path.dirname(ray.__file__), 'cpp'))"
                    OUTPUT_VARIABLE RAY_CPP_HOME OUTPUT_STRIP_TRAILING_WHITESPACE
                    ERROR_QUIET)
endif()
if(NOT EXISTS "${RAY_CPP_HOME}/include/ray/api.h" OR NOT EXISTS "${RAY_CPP_HOME}/lib/libray_api.so")
    message(FATAL_ERROR "ray cpp package not found (set -DRAY_CPP_HOME=/path/to/ray/cpp)")
endif()

add_library(curator-ray-worker SHARED ray_worker.cc partition_task.cc)
add_executable(curator-ray-api ray_driver_main.cc cluster_cpus.cc)
# The job entrypoint of curator-ray (src/ray_job.cc): partitions the input and runs one RunPartition
# Ray task per partition on the cluster.
add_executable(curator-ray-exec curator_ray_exec.cc)

# The backends integration: driver-side executor-config merge / env-override
# warning / sizing validation run against the ported C++ backends logic, and the
# Ray orchestration itself lives in the executor backend (src/backends/ray.cc).
if(TARGET curator)
    # Top-level build: reuse the C++11 library as-is (old ABI matches).
    target_link_libraries(curator-ray-api PRIVATE curator)
    target_link_libraries(curator-ray-worker PRIVATE curator)
    target_link_libraries(curator-ray-exec PRIVATE curator)
    target_sources(curator-ray-api PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/../backends/ray.cc"
        "${CMAKE_CURRENT_SOURCE_DIR}/ray_actor_runtime.cc"
        "${CMAKE_CURRENT_SOURCE_DIR}/directory_queue.cc")
else()
    # Standalone: compile the backends sources next to the driver. The Ray worker
    # rebuilds stages by name, so it needs the stage registry and every stage
    # implementation reachable from build_stage().
    get_filename_component(CURATOR_ROOT "${CMAKE_CURRENT_SOURCE_DIR}/../.." ABSOLUTE)
    set(CURATOR_RAY_STAGE_SOURCES
        "${CURATOR_ROOT}/src/detail/sha256.cc"
        "${CURATOR_ROOT}/src/utils/column_utils.cc"
        "${CURATOR_ROOT}/src/utils/grouping.cc"
        "${CURATOR_ROOT}/src/utils/hash_utils.cc"
        "${CURATOR_ROOT}/src/utils/writer_utils.cc"
        "${CURATOR_ROOT}/src/stages/base.cc"
        "${CURATOR_ROOT}/src/stages/builtin_stages.cc"
        "${CURATOR_ROOT}/src/stages/registry.cc"
        "${CURATOR_ROOT}/src/stages/deduplication/exact_dedup.cc"
        "${CURATOR_ROOT}/src/stages/text/constants.cc"
        "${CURATOR_ROOT}/src/stages/text/modifiers/c4.cc"
        "${CURATOR_ROOT}/src/stages/text/modifiers/fasttext_label.cc"
        "${CURATOR_ROOT}/src/stages/text/modifiers/modifier.cc"
        "${CURATOR_ROOT}/src/stages/text/modifiers/modify_spec.cc"
        "${CURATOR_ROOT}/src/stages/text/modifiers/string.cc"
        "${CURATOR_ROOT}/src/stages/text/modules.cc"
        "${CURATOR_ROOT}/src/stages/text/modules_stages.cc"
        "${CURATOR_ROOT}/src/stages/text/text_utils.cc"
        "${CURATOR_ROOT}/src/stages/text/filters/code.cc"
        "${CURATOR_ROOT}/src/stages/text/filters/detail.cc"
        "${CURATOR_ROOT}/src/stages/text/filters/factory.cc"
        "${CURATOR_ROOT}/src/stages/text/filters/heuristic.cc"
        "${CURATOR_ROOT}/src/stages/text/filters/histogram.cc"
        "${CURATOR_ROOT}/src/stages/text/filters/per_extension.cc"
        "${CURATOR_ROOT}/src/stages/text/filters/score_filter.cc"
        "${CURATOR_ROOT}/src/backends/xenna/executor.cc"
        "${CURATOR_ROOT}/src/third_party/cosmos_xenna/pipelines/private/resources.cc"
        "${CURATOR_ROOT}/src/third_party/cosmos_xenna/pipelines/private/specs.cc"
        "${CURATOR_ROOT}/src/third_party/cosmos_xenna/utils/approx.cc")
    foreach(target curator-ray-worker curator-ray-api curator-ray-exec)
        target_sources(${target} PRIVATE
            "${CURATOR_ROOT}/src/backends/utils.cc"
            "${CURATOR_ROOT}/src/backends/pipeline_spec.cc"
            "${CURATOR_ROOT}/src/backends/rendezvous.cc"
            "${CURATOR_ROOT}/src/stages/text/io/jsonl.cc"
            "${CURATOR_ROOT}/src/python_semantics.cc"
            ${CURATOR_RAY_STAGE_SOURCES})
        target_include_directories(${target} PRIVATE "${CURATOR_ROOT}/include"
            "${CURATOR_ROOT}/src")
    endforeach()
    # The streaming loop (--executor loop) and the scheduler it drives: the closure of
    # pipelines/private/streaming_loop.cc. Only the driver needs it.
    set(CURATOR_RAY_LOOP_SOURCES
        "${CURATOR_ROOT}/src/third_party/cosmos_xenna/pipelines/private/streaming_loop.cc"
        "${CURATOR_ROOT}/src/third_party/cosmos_xenna/pipelines/private/loop_pool.cc"
        "${CURATOR_ROOT}/src/third_party/cosmos_xenna/pipelines/private/batch.cc"
        "${CURATOR_ROOT}/src/third_party/cosmos_xenna/pipelines/private/streaming_queue.cc"
        "${CURATOR_ROOT}/src/third_party/cosmos_xenna/pipelines/private/streaming_autoscaler.cc"
        "${CURATOR_ROOT}/src/third_party/cosmos_xenna/ray_utils/actor_pool.cc"
        "${CURATOR_ROOT}/src/third_party/cosmos_xenna/ray_utils/stage_worker.cc"
        "${CURATOR_ROOT}/src/third_party/cosmos_xenna/scheduling/allocator.cc"
        "${CURATOR_ROOT}/src/third_party/cosmos_xenna/scheduling/autoscaling_algorithms.cc"
        "${CURATOR_ROOT}/src/third_party/cosmos_xenna/scheduling/data_structures.cc"
        "${CURATOR_ROOT}/src/third_party/cosmos_xenna/scheduling/fragmentation_allocation_algorithms.cc"
        "${CURATOR_ROOT}/src/third_party/cosmos_xenna/scheduling/naiive_worker_allocation.cc"
        "${CURATOR_ROOT}/src/third_party/cosmos_xenna/scheduling/resources.cc")
    # Same rounding as the library build (the Rust code does not fuse multiply and add).
    set_source_files_properties(
        "${CURATOR_ROOT}/src/third_party/cosmos_xenna/scheduling/fragmentation_allocation_algorithms.cc"
        "${CURATOR_ROOT}/src/third_party/cosmos_xenna/scheduling/autoscaling_algorithms.cc"
        PROPERTIES COMPILE_OPTIONS "-ffp-contract=off")
    target_sources(curator-ray-exec PRIVATE "${CURATOR_ROOT}/src/backends/job_partition.cc")
    target_sources(curator-ray-api PRIVATE
        "${CURATOR_ROOT}/src/backends/partition.cc"
        "${CURATOR_ROOT}/src/backends/ray.cc"
        "${CURATOR_ROOT}/src/backends/resumable_run.cc"
        "${CURATOR_ROOT}/src/backends/slurm_array.cc"
        "${CURATOR_ROOT}/src/utils/atomic_io.cc"
        "${CURATOR_ROOT}/src/utils/checkpoint.cc"
        "${CURATOR_ROOT}/src/utils/json_value.cc"
        "${CMAKE_CURRENT_SOURCE_DIR}/ray_actor_runtime.cc"
        "${CMAKE_CURRENT_SOURCE_DIR}/directory_queue.cc"
        ${CURATOR_RAY_LOOP_SOURCES})
endif()

foreach(target curator-ray-worker curator-ray-api curator-ray-exec)
    target_include_directories(${target} PRIVATE "${RAY_CPP_HOME}/include"
        "${CMAKE_CURRENT_SOURCE_DIR}")
    target_link_directories(${target} PRIVATE "${RAY_CPP_HOME}/lib")
    target_link_libraries(${target} PRIVATE ray_api pthread dl)
    # Official Ray requirement: libray_api uses the old std::string ABI.
    target_compile_definitions(${target} PRIVATE _GLIBCXX_USE_CXX11_ABI=0)
    set_target_properties(${target} PROPERTIES
        CXX_STANDARD 17 CXX_STANDARD_REQUIRED ON
        BUILD_WITH_INSTALL_RPATH ON
        INSTALL_RPATH "${RAY_CPP_HOME}/lib;$ORIGIN")
endforeach()
# The driver links the worker library for the RAY_REMOTE function pointer;
# Ray workers run the same implementation loaded via code_search_path.
target_link_libraries(curator-ray-api PRIVATE curator-ray-worker)
target_link_libraries(curator-ray-exec PRIVATE curator-ray-worker)

# Minimal in-process check for StageActor's setup/run retry and restart-signal behaviour
# (ray_worker.cc): Init()/ProcessBatch() are plain C++ methods with no Ray dependency of their
# own, so this calls them directly against a deliberately-flaky stage and needs no live Ray
# runtime, only the already-built curator-ray-worker library.
get_filename_component(CURATOR_INCLUDE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../../include" ABSOLUTE)
add_executable(curator-ray-api-retry-test stage_actor_retry_test.cc)
target_include_directories(curator-ray-api-retry-test PRIVATE "${CURATOR_INCLUDE_DIR}"
    "${CMAKE_CURRENT_SOURCE_DIR}")
target_link_libraries(curator-ray-api-retry-test PRIVATE curator-ray-worker)
target_compile_definitions(curator-ray-api-retry-test PRIVATE _GLIBCXX_USE_CXX11_ABI=0)
set_target_properties(curator-ray-api-retry-test PROPERTIES
    CXX_STANDARD 17 CXX_STANDARD_REQUIRED ON
    BUILD_WITH_INSTALL_RPATH ON
    INSTALL_RPATH "$ORIGIN")
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
    include(CTest)
endif()
if(BUILD_TESTING)
    add_test(NAME curator.ray_api_stage_actor_retry COMMAND curator-ray-api-retry-test)
endif()
