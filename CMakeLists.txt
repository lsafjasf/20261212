cmake_minimum_required(VERSION 3.20)

project(sparse_bitmap LANGUAGES CXX)

option(SPARSE_BITMAP_BUILD_TESTS "Build unit tests" ON)
option(SPARSE_BITMAP_BUILD_BENCHMARKS "Build benchmarks" ON)

add_library(sparse_bitmap
    src/sparse_bitmap.cpp
)
add_library(sparse_bitmap::sparse_bitmap ALIAS sparse_bitmap)

target_compile_features(sparse_bitmap PUBLIC cxx_std_20)
target_include_directories(sparse_bitmap
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:include>
)

if(MSVC)
    target_compile_options(sparse_bitmap PRIVATE /W4 /permissive-)
else()
    target_compile_options(sparse_bitmap PRIVATE -Wall -Wextra -Wpedantic)
endif()

if(SPARSE_BITMAP_BUILD_TESTS)
    enable_testing()
    add_executable(sparse_bitmap_tests tests/test_sparse_bitmap.cpp)
    target_link_libraries(sparse_bitmap_tests PRIVATE sparse_bitmap)
    add_test(NAME sparse_bitmap_tests COMMAND sparse_bitmap_tests)
endif()

if(SPARSE_BITMAP_BUILD_BENCHMARKS)
    add_executable(sparse_bitmap_benchmark bench/benchmark.cpp)
    target_link_libraries(sparse_bitmap_benchmark PRIVATE sparse_bitmap)
    if(UNIX)
        target_link_libraries(sparse_bitmap_benchmark PRIVATE rt)
    endif()
    if(SPARSE_BITMAP_BUILD_TESTS)
        add_test(NAME sparse_bitmap_benchmark_targets
                 COMMAND sparse_bitmap_benchmark --enforce-targets)
        set_tests_properties(sparse_bitmap_benchmark_targets
                             PROPERTIES TIMEOUT 60)
    endif()
endif()
