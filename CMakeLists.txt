cmake_minimum_required(VERSION 3.10)
project(curator_cpp VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 11)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

add_library(curator STATIC
    src/eval/llm_judge.cc
    src/backends/base.cc
    src/backends/internal/raft/ray_comms.cc
    src/backends/local.cc
    src/backends/partition.cc
    src/backends/job_partition.cc
    src/backends/ray_package.cc
    src/backends/pipeline_spec.cc
    src/backends/rendezvous.cc
    src/backends/resumable_run.cc
    src/backends/ray_actor_pool/executor.cc
    src/backends/ray_actor_pool/utils.cc
    src/backends/ray_data/diagnostics.cc
    src/backends/ray_data/utils.cc
    src/backends/slurm_array.cc
    src/backends/utils.cc
    src/backends/xenna/adapter.cc
    src/backends/xenna/executor.cc
    src/detail/sha256.cc
    src/core/constants.cc
    src/core/serve/constants.cc
    src/metrics/constants.cc
    src/pipeline/pipeline.cc
    src/stages/base.cc
    src/stages/builtin_stages.cc
    src/stages/registry.cc
    src/python_semantics.cc
    src/stages/deduplication/exact_dedup.cc
    src/stages/interleaved/filter/image_to_text_ratio.cc
    src/stages/interleaved/utils/constants.cc
    src/stages/interleaved/utils/validation_utils.cc
    src/stages/math/download/mime_types.cc
    src/stages/math/modifiers/merge_chunks.cc
    src/stages/synthetic/nemotron_cc/prompts.cc
    src/stages/synthetic/omni/utils/conversation.cc
    src/stages/text/models/utils.cc
    src/stages/text/filters/code.cc
    src/stages/text/filters/detail.cc
    src/stages/text/filters/factory.cc
    src/stages/text/filters/heuristic.cc
    src/stages/text/filters/histogram.cc
    src/stages/text/filters/per_extension.cc
    src/stages/text/filters/score_filter.cc
    src/stages/text/constants.cc
    src/stages/text/io/jsonl.cc
    src/stages/text/modifiers/c4.cc
    src/stages/text/modifiers/fasttext_label.cc
    src/stages/text/modifiers/modifier.cc
    src/stages/text/modifiers/modify_spec.cc
    src/stages/text/modifiers/string.cc
    src/stages/text/modules.cc
    src/stages/text/modules_stages.cc
    src/stages/text/text_utils.cc
    src/tasks/file_group.cc
    src/tasks/interleaved.cc
    src/tasks/lance.cc
    src/tasks/ocr.cc
    src/third_party/cosmos_xenna/pipelines/private/resources.cc
    src/third_party/cosmos_xenna/pipelines/private/specs.cc
    src/third_party/cosmos_xenna/pipelines/private/streaming_queue.cc
    src/third_party/cosmos_xenna/pipelines/private/streaming_autoscaler.cc
    src/third_party/cosmos_xenna/pipelines/private/streaming_loop.cc
    src/third_party/cosmos_xenna/pipelines/private/loop_pool.cc
    src/third_party/cosmos_xenna/pipelines/private/batch.cc
    src/third_party/cosmos_xenna/ray_utils/actor_pool.cc
    src/third_party/cosmos_xenna/ray_utils/stage_worker.cc
    src/third_party/cosmos_xenna/scheduling/allocator.cc
    src/third_party/cosmos_xenna/scheduling/autoscaling_algorithms.cc
    src/third_party/cosmos_xenna/scheduling/data_structures.cc
    src/third_party/cosmos_xenna/scheduling/fragmentation_allocation_algorithms.cc
    src/third_party/cosmos_xenna/scheduling/naiive_worker_allocation.cc
    src/third_party/cosmos_xenna/scheduling/resources.cc
    src/third_party/cosmos_xenna/utils/approx.cc
    src/tasks/video.cc
    src/utils/atomic_io.cc
    src/utils/checkpoint.cc
    src/utils/column_utils.cc
    src/utils/decoder_utils.cc
    src/utils/file_utils.cc
    src/utils/grouping.cc
    src/utils/hash_utils.cc
    src/utils/json_value.cc
    src/utils/split_large_files.cc
    src/utils/prompts.cc
    src/utils/writer_utils.cc)
add_library(curator::curator ALIAS curator)
# The Rust code does not fuse multiply and add; keep the same rounding for the fragmentation and autoscaling ports.
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    set_source_files_properties(src/third_party/cosmos_xenna/scheduling/fragmentation_allocation_algorithms.cc
        src/third_party/cosmos_xenna/scheduling/autoscaling_algorithms.cc
        PROPERTIES COMPILE_OPTIONS "-ffp-contract=off")
endif()
target_include_directories(curator PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/include"
    PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/src")
target_compile_features(curator PUBLIC cxx_std_11)
# ray_utils/stage_worker.cc starts std::threads, so the library needs the thread library (pthread).
find_package(Threads REQUIRED)
target_link_libraries(curator PUBLIC Threads::Threads)

add_executable(curator-cpp src/main.cc)
target_link_libraries(curator-cpp PRIVATE curator::curator)

# C++ entry point that submits pipelines to a Ray cluster via the dashboard Job
# Submission HTTP API (POSIX sockets only, no external dependencies).
add_executable(curator-ray src/ray_job.cc)
target_link_libraries(curator-ray PRIVATE curator::curator)
set_target_properties(curator-ray PROPERTIES CXX_STANDARD 11 CXX_STANDARD_REQUIRED ON)

# Task-level driver on the Ray C++ API (libray_api), in src/ray_api. The prebuilt
# libray_api headers require C++17 (std::string_view), so these targets need a
# C++17-capable compiler while the library stays C++11; they are included in the
# main build only when the active compiler supports it. When built this way the
# WHOLE tree must use the old std::string ABI (-D_GLIBCXX_USE_CXX11_ABI=0), the
# same hard requirement libray_api imposes on any consumer. Otherwise build them
# standalone:
#   cmake -S src/ray_api -B build-rayapi -DCMAKE_CXX_COMPILER=g++-12 && cmake --build build-rayapi
option(CURATOR_WITH_RAY_API "Build the libray_api-based curator-ray-api driver" ON)
if(CURATOR_WITH_RAY_API)
    execute_process(COMMAND python3 -c "import ray, os; print(os.path.join(os.path.dirname(ray.__file__), 'cpp'))"
                    OUTPUT_VARIABLE RAY_CPP_HOME OUTPUT_STRIP_TRAILING_WHITESPACE
                    ERROR_QUIET)
    if(CMAKE_CXX_COMPILER_VERSION VERSION_GREATER_EQUAL 7 AND
       EXISTS "${RAY_CPP_HOME}/include/ray/api.h" AND EXISTS "${RAY_CPP_HOME}/lib/libray_api.so")
        add_subdirectory(src/ray_api)
    else()
        message(WARNING "curator-ray-api not added to this build: requires a C++17 compiler "
                        "(current ${CMAKE_CXX_COMPILER_VERSION}) and the ray-cpp package; "
                        "build it standalone: cmake -S src/ray_api -B build-rayapi "
                        "-DCMAKE_CXX_COMPILER=g++-12 && cmake --build build-rayapi")
    endif()
endif()

if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
    include(CTest)
endif()
if(BUILD_TESTING)
    add_executable(curator-tests tests/pipeline_test.cc)
    target_link_libraries(curator-tests PRIVATE curator::curator)
    add_test(NAME curator.pipeline COMMAND curator-tests)
    add_test(NAME curator.cli COMMAND "${CMAKE_COMMAND}"
        "-DCLI=$<TARGET_FILE:curator-cpp>"
        -P "${CMAKE_CURRENT_SOURCE_DIR}/tests/cli_test.cmake")
    add_executable(curator-score-filter-tests tests/score_filter_test.cc)
    target_link_libraries(curator-score-filter-tests PRIVATE curator::curator)
    target_include_directories(curator-score-filter-tests PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/src")
    add_test(NAME curator.score_filter COMMAND curator-score-filter-tests)
    add_executable(curator-partition-tests tests/partition_test.cc)
    target_link_libraries(curator-partition-tests PRIVATE curator::curator)
    add_test(NAME curator.partition COMMAND curator-partition-tests)
    add_executable(curator-job-partition-tests tests/job_partition_test.cc)
    target_link_libraries(curator-job-partition-tests PRIVATE curator::curator)
    add_test(NAME curator.job_partition COMMAND curator-job-partition-tests)
    add_executable(curator-ray-package-tests tests/ray_package_test.cc)
    target_link_libraries(curator-ray-package-tests PRIVATE curator::curator)
    add_test(NAME curator.ray_package COMMAND curator-ray-package-tests)
    # Node discovery (the dashboard's node summary) and the node pin of curator-ray-api: the parser and the pin function
    # of src/ray_api/cluster_cpus.cc, compiled here directly, so no Ray runtime is needed.
    add_executable(curator-ray-cluster-nodes-tests tests/ray_cluster_nodes_test.cc src/ray_api/cluster_cpus.cc)
    target_include_directories(curator-ray-cluster-nodes-tests PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/src/ray_api")
    target_link_libraries(curator-ray-cluster-nodes-tests PRIVATE curator::curator)
    add_test(NAME curator.ray_cluster_nodes COMMAND curator-ray-cluster-nodes-tests)
    add_executable(curator-checkpoint-tests tests/checkpoint_test.cc)
    target_link_libraries(curator-checkpoint-tests PRIVATE curator::curator)
    target_include_directories(curator-checkpoint-tests PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/src")
    add_test(NAME curator.checkpoint COMMAND curator-checkpoint-tests)
    add_executable(curator-split-large-files-tests tests/split_large_files_test.cc)
    target_link_libraries(curator-split-large-files-tests PRIVATE curator::curator)
    target_include_directories(curator-split-large-files-tests PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/src")
    add_test(NAME curator.split_large_files COMMAND curator-split-large-files-tests
        "${CMAKE_CURRENT_SOURCE_DIR}/tests/fixtures/split_jsonl_golden.txt")
    add_executable(curator-stage-registry-tests tests/stage_registry_test.cc)
    target_link_libraries(curator-stage-registry-tests PRIVATE curator::curator)
    add_test(NAME curator.stage_registry COMMAND curator-stage-registry-tests)
    add_executable(curator-stage-fixture-tests tests/stage_fixture_test.cc)
    target_link_libraries(curator-stage-fixture-tests PRIVATE curator::curator)
    add_test(NAME curator.stage_fixture COMMAND curator-stage-fixture-tests
        "${CMAKE_CURRENT_SOURCE_DIR}/tests/fixtures/cosmos_stages_fixture.txt")
    add_executable(curator-cosmos-xenna-approx-tests tests/cosmos_xenna_approx_test.cc)
    target_link_libraries(curator-cosmos-xenna-approx-tests PRIVATE curator::curator)
    add_test(NAME curator.cosmos_xenna_approx COMMAND curator-cosmos-xenna-approx-tests)
    add_executable(curator-cosmos-xenna-fixed-tests tests/cosmos_xenna_fixed_test.cc)
    target_link_libraries(curator-cosmos-xenna-fixed-tests PRIVATE curator::curator)
    add_test(NAME curator.cosmos_xenna_fixed COMMAND curator-cosmos-xenna-fixed-tests
        "${CMAKE_CURRENT_SOURCE_DIR}/tests/fixed_point_oracle.txt")
    add_executable(curator-cosmos-xenna-resources-tests tests/cosmos_xenna_resources_test.cc)
    target_link_libraries(curator-cosmos-xenna-resources-tests PRIVATE curator::curator)
    add_test(NAME curator.cosmos_xenna_resources COMMAND curator-cosmos-xenna-resources-tests)
    add_executable(curator-cosmos-xenna-data-structures-tests tests/cosmos_xenna_data_structures_test.cc)
    target_link_libraries(curator-cosmos-xenna-data-structures-tests PRIVATE curator::curator)
    add_test(NAME curator.cosmos_xenna_data_structures COMMAND curator-cosmos-xenna-data-structures-tests)
    add_executable(curator-cosmos-xenna-allocator-tests tests/cosmos_xenna_allocator_test.cc)
    target_link_libraries(curator-cosmos-xenna-allocator-tests PRIVATE curator::curator)
    add_test(NAME curator.cosmos_xenna_allocator COMMAND curator-cosmos-xenna-allocator-tests)
    add_executable(curator-cosmos-xenna-naiive-worker-allocation-tests tests/cosmos_xenna_naiive_worker_allocation_test.cc)
    target_link_libraries(curator-cosmos-xenna-naiive-worker-allocation-tests PRIVATE curator::curator)
    add_test(NAME curator.cosmos_xenna_naiive_worker_allocation COMMAND curator-cosmos-xenna-naiive-worker-allocation-tests)
    add_executable(curator-cosmos-xenna-fragmentation-tests tests/cosmos_xenna_fragmentation_test.cc)
    target_link_libraries(curator-cosmos-xenna-fragmentation-tests PRIVATE curator::curator)
    add_test(NAME curator.cosmos_xenna_fragmentation COMMAND curator-cosmos-xenna-fragmentation-tests)
    add_executable(curator-cosmos-xenna-autoscaling-tests tests/cosmos_xenna_autoscaling_test.cc)
    target_link_libraries(curator-cosmos-xenna-autoscaling-tests PRIVATE curator::curator)
    add_test(NAME curator.cosmos_xenna_autoscaling COMMAND curator-cosmos-xenna-autoscaling-tests)
    add_executable(curator-cosmos-xenna-queue-tests tests/cosmos_xenna_queue_test.cc)
    target_link_libraries(curator-cosmos-xenna-queue-tests PRIVATE curator::curator)
    add_test(NAME curator.cosmos_xenna_queue COMMAND curator-cosmos-xenna-queue-tests
        "${CMAKE_CURRENT_SOURCE_DIR}/tests/fixtures/cosmos_queue_fixture.txt")
    add_executable(curator-cosmos-xenna-autoscaler-tests tests/cosmos_xenna_autoscaler_test.cc)
    target_link_libraries(curator-cosmos-xenna-autoscaler-tests PRIVATE curator::curator)
    add_test(NAME curator.cosmos_xenna_autoscaler COMMAND curator-cosmos-xenna-autoscaler-tests
        "${CMAKE_CURRENT_SOURCE_DIR}/tests/fixtures/cosmos_autoscaler_fixture.txt")
    add_executable(curator-cosmos-xenna-actor-pool-tests tests/cosmos_xenna_actor_pool_test.cc)
    target_link_libraries(curator-cosmos-xenna-actor-pool-tests PRIVATE curator::curator)
    add_test(NAME curator.cosmos_xenna_actor_pool COMMAND curator-cosmos-xenna-actor-pool-tests
        "${CMAKE_CURRENT_SOURCE_DIR}/tests/fixtures/cosmos_actor_pool_fixture.txt")
    add_executable(curator-cosmos-xenna-spmd-tests tests/cosmos_xenna_spmd_test.cc)
    target_link_libraries(curator-cosmos-xenna-spmd-tests PRIVATE curator::curator)
    add_test(NAME curator.cosmos_xenna_spmd COMMAND curator-cosmos-xenna-spmd-tests
        "${CMAKE_CURRENT_SOURCE_DIR}/tests/fixtures/cosmos_spmd_fixture.txt")
    add_executable(curator-rendezvous-port-tests tests/rendezvous_port_test.cc)
    target_link_libraries(curator-rendezvous-port-tests PRIVATE curator::curator)
    add_test(NAME curator.rendezvous_port COMMAND curator-rendezvous-port-tests)
    add_executable(curator-cosmos-xenna-spmd-loop-tests tests/cosmos_xenna_spmd_loop_test.cc)
    target_link_libraries(curator-cosmos-xenna-spmd-loop-tests PRIVATE curator::curator)
    add_test(NAME curator.cosmos_xenna_spmd_loop COMMAND curator-cosmos-xenna-spmd-loop-tests)
    add_executable(curator-cosmos-xenna-stage-worker-tests tests/cosmos_xenna_stage_worker_test.cc)
    target_link_libraries(curator-cosmos-xenna-stage-worker-tests PRIVATE curator::curator)
    add_test(NAME curator.cosmos_xenna_stage_worker COMMAND curator-cosmos-xenna-stage-worker-tests)
    add_executable(curator-cosmos-xenna-pipeline-loop-tests tests/cosmos_xenna_pipeline_loop_test.cc)
    target_link_libraries(curator-cosmos-xenna-pipeline-loop-tests PRIVATE curator::curator)
    add_test(NAME curator.cosmos_xenna_pipeline_loop COMMAND curator-cosmos-xenna-pipeline-loop-tests
        "${CMAKE_CURRENT_SOURCE_DIR}/tests/fixtures/cosmos_pipeline_loop_fixture.txt")
    add_executable(curator-cosmos-xenna-batch-tests tests/cosmos_xenna_batch_test.cc)
    target_link_libraries(curator-cosmos-xenna-batch-tests PRIVATE curator::curator)
    add_test(NAME curator.cosmos_xenna_batch COMMAND curator-cosmos-xenna-batch-tests
        "${CMAKE_CURRENT_SOURCE_DIR}/tests/fixtures/cosmos_batch_fixture.txt")
    add_executable(curator-cosmos-xenna-serving-tests tests/cosmos_xenna_serving_test.cc)
    target_link_libraries(curator-cosmos-xenna-serving-tests PRIVATE curator::curator)
    add_test(NAME curator.cosmos_xenna_serving COMMAND curator-cosmos-xenna-serving-tests
        "${CMAKE_CURRENT_SOURCE_DIR}/tests/fixtures/cosmos_serving_fixture.txt")
    find_program(CURATOR_PYTHON python3)
    if(CURATOR_PYTHON)
        add_test(NAME curator.score_filter_parity COMMAND "${CURATOR_PYTHON}"
            "${CMAKE_CURRENT_SOURCE_DIR}/tests/score_filter_parity.py" "$<TARGET_FILE:curator-cpp>"
            "$<TARGET_FILE:curator-score-filter-tests>")
        set_tests_properties(curator.score_filter_parity PROPERTIES SKIP_RETURN_CODE 77)
    endif()
endif()
