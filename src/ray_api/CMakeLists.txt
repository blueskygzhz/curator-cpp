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

add_library(curator-ray-worker SHARED ray_worker.cc)
add_executable(curator-ray-api ray_driver_main.cc)

# The backends integration: driver-side executor-config merge / env-override
# warning / sizing validation run against the ported C++ backends logic, and the
# Ray orchestration itself lives in the executor backend (src/backends/ray.cc).
if(TARGET curator)
    # Top-level build: reuse the C++11 library as-is (old ABI matches).
    target_link_libraries(curator-ray-api PRIVATE curator)
    target_link_libraries(curator-ray-worker PRIVATE curator)
    target_sources(curator-ray-api PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/../backends/ray.cc")
else()
    # Standalone: compile the backends sources next to the driver.
    get_filename_component(CURATOR_ROOT "${CMAKE_CURRENT_SOURCE_DIR}/../.." ABSOLUTE)
    foreach(target curator-ray-worker curator-ray-api)
        target_sources(${target} PRIVATE
            "${CURATOR_ROOT}/src/backends/utils.cc"
            "${CURATOR_ROOT}/src/stages/text/io/jsonl.cc"
            "${CURATOR_ROOT}/src/python_semantics.cc")
        target_include_directories(${target} PRIVATE "${CURATOR_ROOT}/include")
    endforeach()
    target_sources(curator-ray-api PRIVATE
        "${CURATOR_ROOT}/src/backends/partition.cc"
        "${CURATOR_ROOT}/src/backends/ray.cc")
endif()

foreach(target curator-ray-worker curator-ray-api)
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
