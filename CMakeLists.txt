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
    src/stages/text/filters/heuristic.cc
    src/stages/text/filters/histogram.cc
    src/stages/text/filters/per_extension.cc
    src/stages/text/filters/score_filter.cc
    src/stages/text/constants.cc
    src/stages/text/io/jsonl.cc
    src/stages/text/modifiers/c4.cc
    src/stages/text/modifiers/fasttext_label.cc
    src/stages/text/modifiers/modifier.cc
    src/stages/text/modifiers/string.cc
    src/stages/text/modules.cc
    src/stages/text/text_utils.cc
    src/tasks/file_group.cc
    src/tasks/interleaved.cc
    src/tasks/lance.cc
    src/tasks/ocr.cc
    src/third_party/cosmos_xenna/pipelines/private/resources.cc
    src/third_party/cosmos_xenna/pipelines/private/specs.cc
    src/third_party/cosmos_xenna/utils/approx.cc
    src/tasks/video.cc
    src/utils/column_utils.cc
    src/utils/decoder_utils.cc
    src/utils/file_utils.cc
    src/utils/grouping.cc
    src/utils/hash_utils.cc
    src/utils/prompts.cc
    src/utils/writer_utils.cc)
add_library(curator::curator ALIAS curator)
target_include_directories(curator PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/include"
    PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/src")
target_compile_features(curator PUBLIC cxx_std_11)

add_executable(curator-cpp src/main.cc)
target_link_libraries(curator-cpp PRIVATE curator::curator)

# C++ entry point that submits pipelines to a Ray cluster via the dashboard Job
# Submission HTTP API (POSIX sockets only, no external dependencies).
add_executable(curator-ray src/ray_job.cc)
set_target_properties(curator-ray PROPERTIES CXX_STANDARD 11 CXX_STANDARD_REQUIRED ON)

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
    find_program(CURATOR_PYTHON python3)
    if(CURATOR_PYTHON)
        add_test(NAME curator.score_filter_parity COMMAND "${CURATOR_PYTHON}"
            "${CMAKE_CURRENT_SOURCE_DIR}/tests/score_filter_parity.py" "$<TARGET_FILE:curator-cpp>"
            "$<TARGET_FILE:curator-score-filter-tests>")
        set_tests_properties(curator.score_filter_parity PROPERTIES SKIP_RETURN_CODE 77)
    endif()
endif()
