# Standalone-capable CMake project for the libray_api-based Ray driver.
# Built as part of the top-level build when the active compiler supports C++17,
# or standalone (required when the top-level compiler is too old):
#
#   cmake -S src/ray_api -B build-rayapi -DCMAKE_CXX_COMPILER=g++-12
#   cmake --build build-rayapi

cmake_minimum_required(VERSION 3.10)
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
    project(curator-ray-api LANGUAGES CXX)
    set(CMAKE_CXX_STANDARD 17)
    set(CMAKE_CXX_STANDARD_REQUIRED ON)
    set(CMAKE_CXX_EXTENSIONS OFF)
endif()

# The prebuilt libray_api headers require C++17 (std::string_view).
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
foreach(target curator-ray-worker curator-ray-api)
    target_include_directories(${target} PRIVATE "${RAY_CPP_HOME}/include"
        "${CMAKE_CURRENT_SOURCE_DIR}")
    target_link_directories(${target} PRIVATE "${RAY_CPP_HOME}/lib")
    target_link_libraries(${target} PRIVATE ray_api pthread dl)
    set_target_properties(${target} PROPERTIES
        CXX_STANDARD 17 CXX_STANDARD_REQUIRED ON
        BUILD_WITH_INSTALL_RPATH ON
        INSTALL_RPATH "${RAY_CPP_HOME}/lib")
endforeach()
# The driver links the worker library for the RAY_REMOTE function pointer;
# Ray workers run the same implementation loaded via code_search_path.
target_link_libraries(curator-ray-api PRIVATE curator-ray-worker)
